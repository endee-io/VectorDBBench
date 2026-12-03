#!/usr/bin/env bash
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../config.sh"
require_settings DB_HOST SSH_TARGET REDIS_PASSWORD ENDEE_ROOT_TOKEN
# Memory (heap, page cache), load time and disk of one collection per DB, every DB measured the same way.
# usage: ./run.sh <1m|10m> [--dbs "endee milvus qdrant redis vespa"] [--run-id ID]      ./run.sh plan 1m   prints what would run
#   1m  loads the collection fresh          10m  restores it from the S3 backups (needs S3_BUCKET, 10M dataset ground truth)
#   after a crash:  ./run.sh restore        puts every DB's original data back
cmd="${1:?usage: ./run.sh <1m|10m|plan|restore> ...}"; shift
case "$cmd" in
  1m|10m) [ "$cmd" = 10m ] && require_settings S3_BUCKET; exec "$PY" "$ENGINE_DIR/ram_disk/ram_disk.py" run --scale "$cmd" "$@" ;;
  plan)   exec "$PY" "$ENGINE_DIR/ram_disk/ram_disk.py" plan --scale "${1:-1m}" ;;
  restore) exec "$PY" "$ENGINE_DIR/ram_disk/ram_disk.py" restore ;;
  *) exit 1 ;;
esac
