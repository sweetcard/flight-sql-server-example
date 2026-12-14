#!/usr/bin/env bash
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
: "${LEGACY_IMAGE:?provide the cached image tagged 1.4.0.3}"
: "${LEGACY_EXTENSIONS:?provide the matching signed extension directory}"
: "${LIVE_COMPOSE:?read-only eval configuration required}"
: "${LIVE_PROJECT:?read-only eval project required}"
: "${LIVE_NETWORK:?read-only evaluation network required}"
: "${MIGRATION_BUCKET:?provide a fresh isolated bucket name}"
: "${MIGRATION_CODE:?directory containing scripts and rust-poc/migrations}"
export RUN_ID="$(date -u +%Y%m%dT%H%M%S)-$$"
mkdir -p results
log="results/migration-rehearsal-$RUN_ID.log"
echo "LOG $PWD/$log"
{
  date -u
  sha256sum tests/{run_migration_rehearsal.sh,migration_host.py,migration_client.py} \
    "$MIGRATION_CODE"/{scripts/migrate_db_to_catalog.py,scripts/tests/test_migrate_db_to_catalog.py,rust-poc/migrations/catalog_v2_schema.sql}
  python3 -B -u tests/migration_host.py || exit $?
  echo ALL_MIGRATION_REHEARSAL_GATES_EXIT_0
} 2>&1 | tee "$log"
