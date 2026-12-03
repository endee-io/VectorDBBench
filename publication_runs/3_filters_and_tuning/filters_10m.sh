#!/usr/bin/env bash
# 10M run Cohere 10M, best data type per DB, ONE load per DB with the label-filter case, then on
# the same collection: dense (Performance768D10M, 2 passes) + label / int filters (rates, 2 passes each).
# One DB at a time: Redis -> Qdrant -> Endee -> Milvus -> Vespa; each DB is stopped afterwards (collection KEPT, nothing
# is deleted) and the server's RAM is checked before the next one. Redis automatic snapshots are off for this run
# (10M in RAM; a background snapshot could double its memory) and switched back at the end; the runner SAVEs explicitly.
# End: result tables (passes.csv, summary.md). The instances are stopped only if STOP_INSTANCES=1 is set in config.sh.
# A killed / rebooted master never stops the instances and never touches the databases; resume with the same TAG:
#   TAG=<tag> setsid nohup ./filters_10m.sh > /dev/null 2>&1 < /dev/null &
set -u
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../config.sh"
CODE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HERE="${RESULTS_DIR}/filters_10m"; mkdir -p "$HERE"
TAG="${TAG:-10m}"
OUT="$HERE"; mkdir -p "$OUT"; LOG="$OUT/master.log"
RUN_ID="${RUN_ID:-filter_10m}"; RUN_DIR="${RUNS_DIR}/$RUN_ID"
SERVER_ID=${DB_INSTANCE_ID}; CLIENT_ID=${CLIENT_INSTANCE_ID}
SSH=(ssh -n -o BatchMode=yes -o ConnectTimeout=20 ${SSH_TARGET})
DBS="${DBS:-redis qdrant endee milvus vespa}"          # fastest load first (1M load times)
RUN_ENV="${RUN_ENV:-SCALE=10m}"                       # testing: RUN_ENV="SMOKE=1 DENSE_CASE= EXTRA_PYTHONPATH=..."
TOTAL_TIMEOUT="${TOTAL_TIMEOUT:-40h}"
DATA=${DATASET_DIR}/cohere/cohere_large_10m
REDIS_COMPOSE='~/db-builds/redis/docker-compose.yml'
KILLED=""; HOST_GONE=""; FINALIZED=""
log() { echo "[$(date '+%F %T')] $*" | tee -a "$LOG"; }

exec 9>"$HERE/.lock_10m"
flock -n 9 || { echo "another 10M master holds the lock - exiting" | tee -a "$LOG"; exit 1; }

redis_snapshots() {  # off | on   (server's ~/db-builds Redis, this run only)
  if [ "$1" = off ]; then
    "${SSH[@]}" "f=$REDIS_COMPOSE; [ -f \$f.bak_10m ] || cp \$f \$f.bak_10m; grep -q '\"--save\", \"\"' \$f || sed -i 's|\"--requirepass\", \"${REDIS_PASSWORD}\"\\]|\"--requirepass\", \"${REDIS_PASSWORD}\", \"--save\", \"\"]|' \$f; grep -o 'command: .*' \$f" >> "$LOG" 2>&1
  else
    "${SSH[@]}" "f=$REDIS_COMPOSE; [ -f \$f.bak_10m ] && mv \$f.bak_10m \$f; grep -o 'command: .*' \$f" >> "$LOG" 2>&1
  fi
}

stop_ndd() {
  local pid; pid=$("${SSH[@]}" "pgrep -f '^./build/ndd' | head -1" 2>/dev/null)
  [ -z "$pid" ] && return 0
  "${SSH[@]}" "tmux send-keys -t ndd C-c" >> "$LOG" 2>&1
  for _ in $(seq 3600); do "${SSH[@]}" "kill -0 $pid 2>/dev/null" || { log "ndd stopped (pid $pid)"; return 0; }; sleep 1; done
  log "WARNING: ndd (pid $pid) still running after Ctrl-C"
}

finalize() {
  [ -n "$FINALIZED" ] && return; FINALIZED=1
  log "===== finalize"
  {
    echo "# 10M run $TAG"; echo
    echo "| | |"; echo "|---|---|"
    echo "| runner exit | ${RUN_RC:-not run} (0 = finished, 124 = time limit, 75 = DB host unreachable) |"
    echo "| results | $RUN_DIR (passes.csv, footprint.csv, summary.md, ram_checks.txt, commands_*.txt) |"
    echo "| collections | kept, nothing deleted |"
  } > "$OUT/SUMMARY.md"
  grep -h -E "FAILED|ERROR|TIMEOUT|WARNING|ABORT|SKIP|NOT trusted|NOT READY" "$RUN_DIR/run.log" 2>/dev/null > "$OUT/problems.txt" || true
  log "problems: $(wc -l < "$OUT/problems.txt") line(s) -> $OUT/problems.txt"
  if [ -n "$KILLED" ] || [ -n "$HOST_GONE" ]; then
    log "master killed / DB host unreachable - databases and instances left as they are (resume with TAG=$TAG)"; return
  fi
  stop_ndd; "${SSH[@]}" "cd ~/db-builds && ./db.sh stop all" >> "$LOG" 2>&1 || true
  redis_snapshots on; log "Redis automatic snapshots switched back on (server compose restored)"
  sync
  if [ "${STOP_INSTANCES:-0}" = 1 ]; then
    log "stopping instances $SERVER_ID (server) and $CLIENT_ID (client) - stop, not terminate"
    aws ec2 stop-instances --region ${AWS_REGION} --instance-ids "$SERVER_ID" "$CLIENT_ID" >> "$LOG" 2>&1 || log "aws stop-instances FAILED"
  else
    log "instances left running (STOP_INSTANCES=${STOP_INSTANCES:-0})"
  fi
}
trap 'KILLED=1; log "master killed by a signal - instances will NOT be stopped"; exit 130' TERM INT HUP
trap finalize EXIT

log "##### 10M master $TAG   DBS=[$DBS]   RUN_ENV=[$RUN_ENV]   results -> $RUN_DIR"
# ---- preflight
ok=1
"${SSH[@]}" true || { log "PREFLIGHT: DB host not reachable"; ok=""; }
free_gb=$("${SSH[@]}" "df -BG --output=avail / | tail -1 | tr -dc 0-9"); log "DB host free disk: ${free_gb} GB"
[ "${free_gb:-0}" -ge 200 ] || [ "$RUN_ENV" != SCALE=10m ] || { log "PREFLIGHT: less than 200 GB free on the DB host"; ok=""; }
if [ "$RUN_ENV" = SCALE=10m ]; then
  n=$(ls "$DATA"/shuffle_train-*-of-10.parquet 2>/dev/null | wc -l); log "10M dataset: $n of 10 train files"
  [ "$n" = 10 ] || { log "PREFLIGHT: 10M train files missing"; ok=""; }
  for f in test neighbors scalar_labels neighbors_labels_label_{50p,20p,10p,5p,2p,1p,0.2p,0.1p} neighbors_int_{1p,50p,80p,99p}; do
    [ -s "$DATA/$f.parquet" ] || { log "PREFLIGHT: missing $f.parquet"; ok=""; }
  done
fi
[ "${STOP_INSTANCES:-0}" != 1 ] || aws ec2 stop-instances --region ${AWS_REGION} --instance-ids "$SERVER_ID" "$CLIENT_ID" --dry-run 2>&1 | grep -q DryRunOperation \
  || log "PREFLIGHT WARNING: aws stop permission check failed - instances may not be stopped at the end"
[ -n "$ok" ] || { log "PREFLIGHT FAILED - nothing was run"; KILLED=1; exit 2; }
log "preflight ok"

# ---- Redis snapshots off for this run, ndd stopped, nothing running
redis_snapshots off; log "Redis automatic snapshots off for this run"
stop_ndd; "${SSH[@]}" "cd ~/db-builds && ./db.sh stop all" >> "$LOG" 2>&1

# ---- the run (resumable: same TAG -> same RUN_ID, finished steps are skipped)
printf 'TAG=%s\nMASTER=%s\n' "$TAG" "$CODE/filters_10m.sh" > "$HERE/ACTIVE_10M_RUN"
log "===== runner start"
( cd "$CODE" && env $RUN_ENV DBS="$DBS" PHASES=1 RUN_ID="$RUN_ID" timeout --kill-after=120 "$TOTAL_TIMEOUT" ./filters.sh ) >> "$OUT/runner.out" 2>&1
RUN_RC=$?
log "===== runner exit $RUN_RC"
if [ "$RUN_RC" = 75 ]; then HOST_GONE=1; exit 0; fi
rm -f "$HERE/ACTIVE_10M_RUN"

# ---- tables
[ -s "$RUN_DIR/passes.csv" ] || ${PY} "${ENGINE_DIR}/collect_filters.py" "$RUN_DIR" >> "$LOG" 2>&1
log "tables: $RUN_DIR/passes.csv, summary.md"
log "##### done"
exit 0
