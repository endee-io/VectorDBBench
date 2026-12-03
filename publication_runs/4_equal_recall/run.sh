#!/usr/bin/env bash
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../config.sh"
require_settings DB_HOST SSH_TARGET REDIS_PASSWORD ENDEE_ROOT_TOKEN
# Filters at equal recall: for each DB the search depth that gives recall 0.95, then speed and p99 (4 filter cases).
# usage: ./run.sh <1m|10m> [endee milvus qdrant redis vespa ...]      DRY_RUN=1 ./run.sh 1m   prints the plan only
# needs the run folders FILTER_1M_RUN / FILTER_10M_RUN (their load commands) in $RUNS_DIR; 10m also needs the S3 backups.
scale="${1:?usage: ./run.sh <1m|10m> [db ...]}"; shift
case "$scale" in
  1m)  exec "$PY" "$HERE/equal_recall_1m.py"  "$RESULTS_DIR/equal_recall_1m"  "$@" ;;
  10m) require_settings S3_BUCKET; exec "$PY" "$HERE/equal_recall_10m.py" "$RESULTS_DIR/equal_recall_10m" "$@" ;;
  *) exit 1 ;;
esac
