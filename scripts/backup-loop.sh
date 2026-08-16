#!/usr/bin/env bash
# Entrypoint for the postgres-backup sidecar (deploy/Dockerfile.backup):
# runs scripts/backup-postgres.sh on a fixed interval, forever. A failed run
# is logged and retried at the next interval rather than crashing the
# container - a transient DB blip shouldn't stop future backups.
set -euo pipefail

INTERVAL="${BACKUP_INTERVAL_SECONDS:-86400}"

while true; do
  if ! /usr/local/bin/backup-postgres.sh; then
    echo "backup run failed, will retry in ${INTERVAL}s" >&2
  fi
  sleep "$INTERVAL"
done
