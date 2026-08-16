#!/usr/bin/env bash
# Restores an obelix-*.sql.gz dump produced by scripts/backup-postgres.sh
# into a target Postgres DSN. Use this for real disaster recovery, and -
# just as importantly - to actually drill the process once: an untested
# backup isn't a backup.
#
# The dump was taken with --clean --if-exists, so applying it drops any
# matching objects in the target DB first before recreating them. For a
# drill, point --dsn at a scratch database, not the live one, unless you
# specifically mean to overwrite it.
#
# Usage:
#   scripts/restore-postgres.sh --dump <path/to/obelix-*.sql.gz> --dsn <postgres DSN> [--yes]
#
# Requires: gunzip, psql.
set -euo pipefail

DUMP=""
DSN=""
ASSUME_YES=0

while [ $# -gt 0 ]; do
  case "$1" in
    --dump) DUMP="$2"; shift 2 ;;
    --dsn) DSN="$2"; shift 2 ;;
    --yes) ASSUME_YES=1; shift ;;
    *) echo "unknown argument: $1" >&2; exit 1 ;;
  esac
done

if [ -z "$DUMP" ] || [ -z "$DSN" ]; then
  echo "usage: $0 --dump <path> --dsn <postgres DSN> [--yes]" >&2
  exit 1
fi
if [ ! -f "$DUMP" ]; then
  echo "no such dump file: $DUMP" >&2
  exit 1
fi

if [ "$ASSUME_YES" -ne 1 ]; then
  echo "This will apply $DUMP to the target DSN, dropping/recreating any objects it contains."
  read -r -p "Type 'restore' to continue: " CONFIRM
  if [ "$CONFIRM" != "restore" ]; then
    echo "aborted" >&2
    exit 1
  fi
fi

gunzip -c "$DUMP" | psql --dbname="$DSN" -v ON_ERROR_STOP=1
echo "restored $DUMP into the target database"
