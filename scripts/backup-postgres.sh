#!/usr/bin/env bash
# Dumps the self-hosted Postgres registry DB to a local, gzipped, timestamped
# file, prunes local dumps past the retention window, and - if BACKUP_S3_*
# is configured - uploads the dump off-box to an S3-compatible bucket (R2,
# MinIO, etc). Meant to run on a schedule; see the postgres-backup service
# in docker-compose.yml (scripts/backup-loop.sh wraps this in a sleep loop
# for that container). Safe to also run by hand for an ad-hoc backup.
#
# The upload prefix (default "postgres-backups/") can't collide with
# object-backend keys - those are always 64-character hex SHA-256 hashes
# with no path separators (internal/api/objects.go) - so it's safe to reuse
# the same bucket the R2 backend already writes to, if you want to.
#
# Env vars:
#   OBELIX_POSTGRES_DSN         - required, the same DSN obelixd connects with
#   BACKUP_DIR                  - local dump directory, default /backups
#   BACKUP_RETENTION_DAYS       - delete local dumps older than this, default 7
#   BACKUP_S3_ENDPOINT          - set to enable off-box upload (e.g. R2 account URL)
#   BACKUP_S3_BUCKET            - required if BACKUP_S3_ENDPOINT is set
#   BACKUP_S3_ACCESS_KEY_ID     - required if BACKUP_S3_ENDPOINT is set
#   BACKUP_S3_SECRET_ACCESS_KEY - required if BACKUP_S3_ENDPOINT is set
#   BACKUP_S3_PREFIX            - key prefix in the bucket, default postgres-backups
#
# Requires: pg_dump, gzip, and (only for upload) rclone.
set -euo pipefail
umask 077 # dumps hold the whole registry; keep them owner-only

DSN="${OBELIX_POSTGRES_DSN:?set OBELIX_POSTGRES_DSN}"
BACKUP_DIR="${BACKUP_DIR:-/backups}"
RETENTION_DAYS="${BACKUP_RETENTION_DAYS:-7}"

mkdir -p "$BACKUP_DIR"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
DUMP_FILE="$BACKUP_DIR/obelix-$STAMP.sql.gz"
TMP_FILE="$DUMP_FILE.tmp"
# A failed pg_dump would otherwise leave a partial .tmp behind on every
# failed run, never matched by the retention prune below.
trap 'rm -f "$TMP_FILE"' EXIT

# --clean --if-exists makes the dump idempotent to restore (drops matching
# objects first), which is what scripts/restore-postgres.sh relies on.
pg_dump --format=plain --no-owner --clean --if-exists --dbname="$DSN" | gzip > "$TMP_FILE"
mv "$TMP_FILE" "$DUMP_FILE"
echo "wrote $DUMP_FILE ($(du -h "$DUMP_FILE" | cut -f1))"

find "$BACKUP_DIR" -name 'obelix-*.sql.gz' -mtime "+$RETENTION_DAYS" -print -delete

if [ -n "${BACKUP_S3_ENDPOINT:-}" ]; then
  : "${BACKUP_S3_BUCKET:?set BACKUP_S3_BUCKET to upload backups off-box}"
  : "${BACKUP_S3_ACCESS_KEY_ID:?set BACKUP_S3_ACCESS_KEY_ID}"
  : "${BACKUP_S3_SECRET_ACCESS_KEY:?set BACKUP_S3_SECRET_ACCESS_KEY}"
  PREFIX="${BACKUP_S3_PREFIX:-postgres-backups}"
  # Remote defined purely through env vars, so the credentials never hit a
  # config file. no_check_bucket: a bucket-scoped key (e.g. an R2 token)
  # may not be allowed to create or probe buckets, only to write objects.
  export RCLONE_CONFIG_BACKUPTARGET_TYPE=s3
  export RCLONE_CONFIG_BACKUPTARGET_PROVIDER=Other
  export RCLONE_CONFIG_BACKUPTARGET_ENDPOINT="$BACKUP_S3_ENDPOINT"
  export RCLONE_CONFIG_BACKUPTARGET_ACCESS_KEY_ID="$BACKUP_S3_ACCESS_KEY_ID"
  export RCLONE_CONFIG_BACKUPTARGET_SECRET_ACCESS_KEY="$BACKUP_S3_SECRET_ACCESS_KEY"
  export RCLONE_CONFIG_BACKUPTARGET_NO_CHECK_BUCKET=true
  rclone --config "" copyto "$DUMP_FILE" "backuptarget:$BACKUP_S3_BUCKET/$PREFIX/$(basename "$DUMP_FILE")"
  echo "uploaded to $BACKUP_S3_BUCKET/$PREFIX/$(basename "$DUMP_FILE")"
else
  echo "BACKUP_S3_ENDPOINT not set - dump stays local only, in the obelix-postgres-backups volume." >&2
fi
