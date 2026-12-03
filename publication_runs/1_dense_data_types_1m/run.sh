#!/usr/bin/env bash
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../config.sh"
require_settings DB_HOST SSH_TARGET REDIS_PASSWORD ENDEE_ROOT_TOKEN
# usage: ./run.sh <endee|endee-search|milvus|qdrant|redis|vespa|all>
#   LABELS=a,b   run only some data types / configurations      DRY_RUN=1   only check that every command parses
#   RUN_ID=<id>  resume an interrupted run (finished configurations are skipped)
# DRY_RUN=1 touches no database for endee, milvus and qdrant; for endee-search, redis and vespa it only checks the script syntax.
if [ -n "${DRY_RUN:-}" ]; then
  case "${1:-}" in
    endee-search) bash -n "$HERE/endee_search.sh" && echo "syntax OK (no dry run for endee-search)"; exit $? ;;
    redis)        bash -n "$HERE/redis.sh" && echo "syntax OK (no dry run for redis)"; exit $? ;;
    vespa)        bash -n "$HERE/vespa.sh" && echo "syntax OK (no dry run for vespa)"; exit $? ;;
  esac
fi
case "${1:-}" in
  endee)        exec "$HERE/endee.sh" ;;
  endee-search) exec "$HERE/endee_search.sh" ;;
  milvus)       exec "$HERE/milvus.sh" ;;
  qdrant)       exec "$HERE/qdrant.sh" ;;
  redis)        exec "$HERE/redis.sh" ;;
  vespa)        exec "$HERE/vespa.sh" ;;
  all)          export RUN_ID="${RUN_ID:-dense_1m}"
                for t in redis vespa qdrant milvus endee; do "$HERE/run.sh" "$t" || echo "$t failed (exit $?) - continuing"; done ;;
  *) sed -n '3,6p' "$0"; exit 1 ;;
esac
