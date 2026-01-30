#!/bin/bash
#
# Auto-backup script for DuckDB database files.
# Can be called from startup scripts or manually.
#
# Usage: backup_database.sh <database_path> [backup_dir] [keep_count]
#
# Environment variables (used as defaults when arguments are not provided):
#   AUTO_BACKUP       - "1" (default) to enable, "0" to disable
#   BACKUP_DIR        - Backup directory (default: same directory as database)
#   BACKUP_KEEP_COUNT - Number of recent backups to keep (default: 3)
#

set -e

DATABASE_PATH="${1}"
BACKUP_DIRECTORY="${2:-${BACKUP_DIR}}"
KEEP_COUNT="${3:-${BACKUP_KEEP_COUNT:-3}}"
AUTO_BACKUP_FLAG="${AUTO_BACKUP:-1}"

# Check if backup is disabled
if [ "${AUTO_BACKUP_FLAG}" = "0" ]; then
    echo "[backup] Auto-backup is disabled (AUTO_BACKUP=0). Skipping."
    return 0 2>/dev/null || exit 0
fi

# Validate database path argument
if [ -z "${DATABASE_PATH}" ]; then
    echo "[backup] No database path provided. Skipping backup."
    return 0 2>/dev/null || exit 0
fi

# Skip if database file does not exist (first run)
if [ ! -f "${DATABASE_PATH}" ]; then
    echo "[backup] Database file '${DATABASE_PATH}' does not exist. Skipping backup (likely first run)."
    return 0 2>/dev/null || exit 0
fi

# Determine backup directory
if [ -z "${BACKUP_DIRECTORY}" ]; then
    BACKUP_DIRECTORY=$(dirname "${DATABASE_PATH}")
fi

# Create backup directory if it doesn't exist
mkdir -p "${BACKUP_DIRECTORY}"

# Generate timestamp
TIMESTAMP=$(date +"%Y%m%d_%H%M%S")
DB_BASENAME=$(basename "${DATABASE_PATH}")

# Create backup
BACKUP_FILE="${BACKUP_DIRECTORY}/${DB_BASENAME}.bak.${TIMESTAMP}"
cp "${DATABASE_PATH}" "${BACKUP_FILE}"
echo "[backup] Created backup: ${BACKUP_FILE}"

# Also backup WAL file if it exists
WAL_FILE="${DATABASE_PATH}.wal"
if [ -f "${WAL_FILE}" ]; then
    WAL_BACKUP="${BACKUP_DIRECTORY}/${DB_BASENAME}.wal.bak.${TIMESTAMP}"
    cp "${WAL_FILE}" "${WAL_BACKUP}"
    echo "[backup] Created WAL backup: ${WAL_BACKUP}"
fi

# Clean up old backups, keeping only the most recent KEEP_COUNT
# Note: use bash subshell to avoid zsh glob errors when sourced from zsh
if [ "${KEEP_COUNT}" -gt 0 ] 2>/dev/null; then
    # Clean old database backups
    OLD_BACKUPS=$(/bin/bash -c "ls -1t \"${BACKUP_DIRECTORY}/${DB_BASENAME}.bak.\"* 2>/dev/null" | tail -n +$((KEEP_COUNT + 1)))
    if [ -n "${OLD_BACKUPS}" ]; then
        echo "${OLD_BACKUPS}" | while read -r old_file; do
            rm -f "${old_file}"
            echo "[backup] Removed old backup: ${old_file}"
        done
    fi

    # Clean old WAL backups
    OLD_WAL_BACKUPS=$(/bin/bash -c "ls -1t \"${BACKUP_DIRECTORY}/${DB_BASENAME}.wal.bak.\"* 2>/dev/null" | tail -n +$((KEEP_COUNT + 1)))
    if [ -n "${OLD_WAL_BACKUPS}" ]; then
        echo "${OLD_WAL_BACKUPS}" | while read -r old_file; do
            rm -f "${old_file}"
            echo "[backup] Removed old WAL backup: ${old_file}"
        done
    fi
fi

echo "[backup] Backup complete. Keeping latest ${KEEP_COUNT} backup(s)."
