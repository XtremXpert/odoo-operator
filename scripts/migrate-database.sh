#!/bin/sh
# Migrates an Odoo database from one PostgreSQL cluster to another.
#
# Creates the role on the destination cluster, prepares the destination's
# extensions, pipes pg_dump | pg_restore, and verifies the result: the Odoo
# base tables must exist and the indexes must match the source.
#
# Required env vars:
#   SRC_HOST, SRC_PORT, SRC_ADMIN_USER, SRC_ADMIN_PASSWORD — source cluster admin
#   DST_HOST, DST_PORT, DST_ADMIN_USER, DST_ADMIN_PASSWORD — destination cluster admin
#   DB_USER, DB_PASSWORD — Odoo database role credentials
#   DB_NAME              — database name to migrate

# Do NOT add -x here: the shell trace expands secrets held in env into the
# container log, which ships to the cluster log aggregator.
set -e

echo "=== Starting database cluster migration ==="
echo "Source:      $SRC_HOST:$SRC_PORT"
echo "Destination: $DST_HOST:$DST_PORT"
echo "Database:    $DB_NAME"
echo "Role:        $DB_USER"

# 1. Create role on destination cluster (idempotent).
echo "=== Ensuring role on destination cluster ==="
PGPASSWORD=$DST_ADMIN_PASSWORD psql \
  -h "$DST_HOST" -p "$DST_PORT" -U "$DST_ADMIN_USER" -d postgres \
  -c "DO \$\$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$DB_USER') THEN CREATE ROLE \"$DB_USER\" WITH PASSWORD '$DB_PASSWORD' CREATEDB LOGIN; END IF; END \$\$;"

# 2. Drop target database on destination if exists (idempotent).
#
#    WITH (FORCE) terminates any backend still attached to the database
#    (PostgreSQL 13+).  Nothing should be connected to the destination during a
#    migration, but a stray session used to block the drop and surface one line
#    later as a misleading "already exists" from createdb (issue #172).
#
#    The failure is NOT masked with `|| true`: if the drop cannot happen, the
#    createdb below cannot succeed either, and the drop's error message is the
#    one that says why.
echo "=== Dropping existing database on destination (if any) ==="
PGPASSWORD=$DST_ADMIN_PASSWORD psql \
  -h "$DST_HOST" -p "$DST_PORT" -U "$DST_ADMIN_USER" -d postgres \
  -c "DROP DATABASE IF EXISTS \"$DB_NAME\" WITH (FORCE)"

# 3. Create empty database on destination owned by the role.
echo "=== Creating database on destination ==="
PGPASSWORD=$DST_ADMIN_PASSWORD createdb \
  -h "$DST_HOST" -p "$DST_PORT" -U "$DST_ADMIN_USER" -O "$DB_USER" "$DB_NAME"

# 3b. Prepare the destination the way a running instance is prepared, BEFORE
#     the restore writes into it.
#
#     Every Odoo database builds trigram indexes over unaccent(): GIN on text
#     columns, GIST on jsonb expressions.  PostgreSQL refuses such an index
#     unless unaccent(text) is IMMUTABLE, and the stock extension function is
#     STABLE.  The operator marks it IMMUTABLE on a live instance, but the
#     target database does not exist yet when the migration starts — so the
#     restore created those indexes against the STABLE function and PostgreSQL
#     rejected every one of them.  On 2026-12-05 that silently cost 20 indexes
#     (25 errors, all ignored by the '|| true' below), on staging.
#
#     Mirror the source: only prepare unaccent when the source has it.
SRC_HAS_UNACCENT=$(PGPASSWORD=$SRC_ADMIN_PASSWORD psql \
  -h "$SRC_HOST" -p "$SRC_PORT" -U "$SRC_ADMIN_USER" -d "$DB_NAME" -t -A \
  -c "SELECT count(*) FROM pg_extension WHERE extname = 'unaccent'")
if [ "$SRC_HAS_UNACCENT" = "1" ]; then
    echo "=== Preparing unaccent on destination ==="
    # The tenant installs both extensions (they are trusted): the extensions
    # then belong to the role that also owns the tables, so the dump's
    # COMMENT ON EXTENSION statements replay cleanly.  Only the volatility
    # change needs the admin, because the tenant does not own the function.
    PGPASSWORD=$DB_PASSWORD psql \
      -h "$DST_HOST" -p "$DST_PORT" -U "$DB_USER" -d "$DB_NAME" \
      -c "CREATE EXTENSION IF NOT EXISTS pg_trgm" \
      -c "CREATE EXTENSION IF NOT EXISTS unaccent"
    PGPASSWORD=$DST_ADMIN_PASSWORD psql \
      -h "$DST_HOST" -p "$DST_PORT" -U "$DST_ADMIN_USER" -d "$DB_NAME" \
      -c "ALTER FUNCTION unaccent(text) IMMUTABLE"
fi

# 4. Pipe pg_dump from source into pg_restore on destination.
#    Dump with admin creds (full access to read), restore with the Odoo user
#    so tables are owned by the correct role.
echo "=== Migrating data (pg_dump | pg_restore) ==="
PGPASSWORD=$SRC_ADMIN_PASSWORD pg_dump \
  -h "$SRC_HOST" -p "$SRC_PORT" -U "$SRC_ADMIN_USER" -d "$DB_NAME" \
  --format=custom --no-owner | \
PGPASSWORD=$DB_PASSWORD pg_restore \
  -h "$DST_HOST" -p "$DST_PORT" -U "$DB_USER" -d "$DB_NAME" \
  --no-owner || true

# 5. Verify the migrated database has core Odoo tables.
echo "=== Verifying migration integrity ==="
TABLE_COUNT=$(PGPASSWORD=$DB_PASSWORD psql \
  -h "$DST_HOST" -p "$DST_PORT" -U "$DB_USER" -d "$DB_NAME" -t -A \
  -c "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public' AND table_name IN ('ir_module_module', 'res_users', 'ir_config_parameter');" 2>/dev/null || echo "0")
if [ "$TABLE_COUNT" -lt 3 ]; then
    echo "FATAL: migration verification failed — expected core tables not found (count=$TABLE_COUNT)"
    echo "Cleaning up failed database on destination..."
    PGPASSWORD=$DST_ADMIN_PASSWORD psql \
      -h "$DST_HOST" -p "$DST_PORT" -U "$DST_ADMIN_USER" -d postgres \
      -c "DROP DATABASE IF EXISTS \"$DB_NAME\" WITH (FORCE)" || true
    exit 1
fi
echo "Verification passed: $TABLE_COUNT/3 core tables found"

# 6. Verify the index parity.
#
#    A restore that silently drops an index is not a successful migration: the
#    instance serves, and every search that relied on the index degrades to a
#    sequential scan.  The three-table check above cannot see that.  Compare
#    the index *names* so the message says which ones are missing.
echo "=== Verifying index parity ==="
SRC_IDX=$(PGPASSWORD=$SRC_ADMIN_PASSWORD psql \
  -h "$SRC_HOST" -p "$SRC_PORT" -U "$SRC_ADMIN_USER" -d "$DB_NAME" -t -A \
  -c "SELECT indexname FROM pg_indexes WHERE schemaname = 'public' ORDER BY 1")
DST_IDX=$(PGPASSWORD=$DB_PASSWORD psql \
  -h "$DST_HOST" -p "$DST_PORT" -U "$DB_USER" -d "$DB_NAME" -t -A \
  -c "SELECT indexname FROM pg_indexes WHERE schemaname = 'public' ORDER BY 1")
if [ "$SRC_IDX" != "$DST_IDX" ]; then
    echo "FATAL: index parity broken between source and destination"
    printf '%s\n' "$SRC_IDX" | sort > /tmp/src-indexes.txt
    printf '%s\n' "$DST_IDX" | sort > /tmp/dst-indexes.txt
    echo "Missing on destination:"
    comm -23 /tmp/src-indexes.txt /tmp/dst-indexes.txt | head -20 | sed 's/^/  - /'
    echo "Cleaning up failed database on destination..."
    PGPASSWORD=$DST_ADMIN_PASSWORD psql \
      -h "$DST_HOST" -p "$DST_PORT" -U "$DST_ADMIN_USER" -d postgres \
      -c "DROP DATABASE IF EXISTS \"$DB_NAME\" WITH (FORCE)" || true
    exit 1
fi
echo "Index parity verified: $(printf '%s\n' "$DST_IDX" | wc -l) indexes"

echo "=== Database cluster migration complete ==="
