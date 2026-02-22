#!/bin/bash
set -e

# Auto-backup database before starting server (non-fatal: backup failure must not block startup)
if [ -n "${DATABASE_FILENAME}" ] && [ -f "${DATABASE_FILENAME}" ]; then
    bash /opt/flight_sql/scripts/backup_database.sh "${DATABASE_FILENAME}" || \
        echo "[entrypoint] WARNING: backup failed, continuing startup"
fi

exec flight_sql_server "$@"
