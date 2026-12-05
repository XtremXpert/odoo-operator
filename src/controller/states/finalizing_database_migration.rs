//! FinalizingDatabaseMigration state — migration Job succeeded, switching over.
//!
//! The `ensure()` method keeps deployments at zero.  The transition actions
//! clean up the migration Job, keep the source role and database (opt-out
//! annotation `odoo.bemade.org/drop-source-database`), and update
//! `status.activeCluster` so the mismatch guard clears.

use async_trait::async_trait;
use k8s_openapi::api::batch::v1::Job;
use kube::api::{Api, DeleteParams, Patch, PatchParams, ResourceExt};
use serde_json::json;
use tracing::{info, warn};

use crate::crd::odoo_instance::OdooInstance;
use crate::error::Result;
use crate::helpers::odoo_username;

use super::super::helpers::{cron_depl_name, delete_job_credentials_secret, FIELD_MANAGER};
use super::super::odoo_instance::{load_postgres_cluster_by_name, Context};
use super::super::state_machine::{scale_deployment, ReconcileSnapshot};
use super::State;

pub struct FinalizingDatabaseMigration;

#[async_trait]
impl State for FinalizingDatabaseMigration {
    async fn ensure(
        &self,
        instance: &OdooInstance,
        ctx: &Context,
        _snapshot: &ReconcileSnapshot,
    ) -> Result<()> {
        let ns = instance.namespace().unwrap_or_default();
        let inst_name = instance.name_any();
        let client = &ctx.client;

        // Keep both deployments at 0 until transition fires.
        scale_deployment(client, &inst_name, &ns, 0).await?;
        scale_deployment(client, &cron_depl_name(instance), &ns, 0).await?;

        Ok(())
    }
}

/// Transition action: delete migration Job, clean up old cluster, update activeCluster.
/// Called by `CompleteDatabaseMigration` when entering this phase.
pub async fn complete_database_migration(instance: &OdooInstance, ctx: &Context) -> Result<()> {
    let ns = instance.namespace().unwrap_or_default();
    let inst_name = instance.name_any();
    let client = &ctx.client;

    // 1. Delete the migration Job.
    if let Some(ref job_name) = instance
        .status
        .as_ref()
        .and_then(|s| s.db_migration_job_name.clone())
    {
        let jobs: Api<Job> = Api::namespaced(client.clone(), &ns);
        match jobs.delete(job_name, &DeleteParams::background()).await {
            Ok(_) => info!(%inst_name, %job_name, "deleted database migration job"),
            Err(e) => warn!(%inst_name, %job_name, %e, "failed to delete migration job"),
        }
    }

    // 2. Drop the short-lived Secret that held the two cluster admin passwords.
    //    Its owner reference would collect it eventually, but the credentials
    //    should not outlive the Job that needed them.
    let creds_secret = super::migrating_database::migration_creds_secret_name(&inst_name);
    if let Err(e) = delete_job_credentials_secret(client, &ns, &creds_secret).await {
        warn!(%inst_name, %creds_secret, %e, "failed to delete migration credentials secret");
    }

    // 3. Keep the source role and database, unless explicitly told otherwise.
    //
    //    This used to call `delete_role` on the old cluster. `delete_role` first
    //    drops every database owned by the role, so a successful migration
    //    destroyed the last local copy of the data: no rollback, nothing to
    //    compare against. Seen on 2026-12-05 — six databases, maison included,
    //    vanished from the `main` cluster the moment their instances switched.
    //
    //    A migration is a move, but the operator must not be the one deciding
    //    the copy is disposable: the source costs disk and buys a rollback.
    //    Opt out with the annotation `odoo.bemade.org/drop-source-database:
    //    "true"` when the source really is to be reclaimed.
    const DROP_SOURCE_ANNOTATION: &str = "odoo.bemade.org/drop-source-database";
    if let Some(ref old_cluster_name) = instance
        .status
        .as_ref()
        .and_then(|s| s.migration_previous_cluster.clone())
    {
        let drop_source = instance
            .metadata
            .annotations
            .as_ref()
            .and_then(|a| a.get(DROP_SOURCE_ANNOTATION))
            .is_some_and(|v| v == "true");
        if drop_source {
            match load_postgres_cluster_by_name(ctx, old_cluster_name).await {
                Ok(old_pg) => {
                    let username = odoo_username(&ns, &inst_name);
                    if let Err(e) = ctx.postgres.delete_role(&old_pg, &username).await {
                        warn!(
                            %inst_name, %old_cluster_name, %e,
                            "failed to drop old role on source cluster — manual cleanup may be needed"
                        );
                    } else {
                        info!(%inst_name, %old_cluster_name, "dropped old role on source cluster");
                    }
                }
                Err(e) => {
                    warn!(
                        %inst_name, %old_cluster_name, %e,
                        "failed to load old cluster config — cannot drop old role"
                    );
                }
            }
        } else {
            info!(
                %inst_name, %old_cluster_name,
                "keeping the source role and database after the migration"
            );
        }
    }

    // 4. Update activeCluster to the new cluster.
    let (new_cluster_name, _) =
        super::super::odoo_instance::load_postgres_cluster(ctx, instance).await?;
    let api: Api<OdooInstance> = Api::namespaced(client.clone(), &ns);
    let patch = json!({
        "status": {
            "activeCluster": &new_cluster_name,
        }
    });
    api.patch_status(
        &inst_name,
        &PatchParams::apply(FIELD_MANAGER),
        &Patch::Merge(&patch),
    )
    .await?;
    info!(%inst_name, %new_cluster_name, "updated activeCluster after database migration");

    Ok(())
}

/// Transition action: clear migration status fields.
/// Called by `ClearDatabaseMigrationStatus` when leaving this phase.
pub async fn clear_database_migration_status(instance: &OdooInstance, ctx: &Context) -> Result<()> {
    let ns = instance.namespace().unwrap_or_default();
    let inst_name = instance.name_any();
    let api: Api<OdooInstance> = Api::namespaced(ctx.client.clone(), &ns);
    let patch = json!({
        "status": {
            "dbMigrationJobName": null,
            "migrationPreviousCluster": null,
            "message": null,
        }
    });
    api.patch_status(
        &inst_name,
        &PatchParams::apply(FIELD_MANAGER),
        &Patch::Merge(&patch),
    )
    .await?;
    Ok(())
}
