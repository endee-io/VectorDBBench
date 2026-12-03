#!/usr/bin/env bash
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../config.sh"
require_settings DB_HOST SSH_TARGET REDIS_PASSWORD ENDEE_ROOT_TOKEN
# usage: ./run.sh <1m|10m|tune-1m|tune-10m>
#   1m        load once per DB with a label field, then every label and number-range filter, 2 passes each (Cohere 1M)
#   10m       the same on Cohere 10M, DB after DB (filters_10m.sh); resume an interrupted run with the same TAG=<tag>
#   tune-*    the search-depth tuning (Tuned Comparison sheet) on the kept collections of that run: RUN_ID=<run folder name> ./run.sh tune-10m
#   DBS="endee qdrant"  limit to some databases       DRY_RUN is not available here: use SMOKE=1 for a quick end-to-end check on 100K
case "${1:-}" in
  1m)      export SCALE=1m PHASES="${PHASES:-1}" RUN_ID="${RUN_ID:-filter_1m}";  exec "$HERE/filters.sh" ;;
  10m)     exec "$HERE/filters_10m.sh" ;;
  tune-1m) export SCALE=1m PHASES=tune RUN_ID="${RUN_ID:-filter_1m}";  exec "$HERE/filters.sh" ;;
  tune-10m) export SCALE=10m PHASES=tune RUN_ID="${RUN_ID:-filter_10m}"; exec "$HERE/filters.sh" ;;
  *) sed -n '3,8p' "$0"; exit 1 ;;
esac
