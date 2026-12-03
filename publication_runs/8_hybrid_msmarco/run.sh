#!/usr/bin/env bash
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../config.sh"
require_settings DB_HOST SSH_TARGET REDIS_PASSWORD ENDEE_ROOT_TOKEN
# usage: ./run.sh [--only endee,milvus,...] [--dry-run]       RUN_DIR=<folder> ./run.sh   resumes an interrupted run
[ -x "$XPY" ] || { echo "hybrid environment not found: $XPY  (run setup/1_client.sh)"; exit 1; }
RUN_DIR="${RUN_DIR:-$RESULTS_DIR/hybrid_msmarco/run}"; mkdir -p "$(dirname "$RUN_DIR")"
exec "$XPY" "$HERE/hybrid_msmarco.py" "$RUN_DIR" "$@"
