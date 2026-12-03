#!/usr/bin/env bash
# speed-vs-recall (: speed-vs-recall curves, 10M then 1M, dense k = 30, 16 clients: 8 ef values (30 50 80 128 200 320 512 1024) per DB, each run 3 times
# after the first load and 3 times after a reload (6 runs per ef, nothing averaged, best run highlighted in the results). DB setups: Endee, Milvus
# BFLOAT16, Milvus FLOAT16, Qdrant, Redis, Vespa. 10M: collections RESTORED from S3 (both rounds) on r7i.2xlarge; 1M: loaded fresh (both rounds) on
# c7i.2xlarge (the script switches the DB server). Details: speed_vs_recall.py.
# Start:    nohup setsid ./speed_vs_recall.sh > speed_vs_recall.out 2>&1 < /dev/null &
# RESUME:   RESUME=run_<date_time> nohup setsid ./speed_vs_recall.sh >> speed_vs_recall.out 2>&1 < /dev/null &
#   -> every finished run is skipped (each run is a file), a round with all runs done is not restored / loaded again, an interrupted round is restored
#      again and continues with its missing runs. Only 1 scale:  SCALES=1m ./speed_vs_recall.sh
# Guards: preflight (nothing changed if it fails), hung-server restart (exit 4 -> restart + continue, 3x per scale), disk watchdog, Redis compose changed only
# for the Redis rounds and restored + VERIFIED, original Milvus data (the kept FLOAT16 collection) moved aside by ram_disk.py and put back + checked, on a
# shutdown signal the DB server is left alone; at the normal end the summary is written, then (only if STOP_INSTANCES=1) BOTH instances are
# stopped.
set -u
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../config.sh"
CODE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; HERE="${RESULTS_DIR}/speed_vs_recall"; mkdir -p "$HERE"; DRY=${DRY_RUN:-0}; RESUME=${RESUME:-}
if [ -n "$RESUME" ]; then
  if [ -d "$HERE/$RESUME" ]; then OUT=$(cd "$HERE/$RESUME" && pwd); elif [ -d "$RESUME" ]; then OUT=$(cd "$RESUME" && pwd); else echo "no such run folder: $RESUME"; exit 2; fi
else
OUT=$HERE/$([ "$DRY" = 1 ] && echo dryrun || echo run); fi; mkdir -p $OUT; LOG=$OUT/run.log
ID=${DB_INSTANCE_ID}; CLIENT_ID=${CLIENT_INSTANCE_ID}; REG=${AWS_REGION}; H=${DB_HOST}; HOME_TYPE=r7i.2xlarge; AZ=${AWS_AZ}
PY=${PY}; RAM=${ENGINE_DIR}/ram_disk
MAX_HOURS=${MAX_HOURS:-40}; SCALES=${SCALES:-"10m 1m"}; T_START=$(date +%s); FINALIZED=0; SIGNALLED=0; CUR_PG=""; DISK_MIN=${DISK_MIN:-20}
SSH=(ssh -n -o BatchMode=yes -o ConnectTimeout=20 -o ServerAliveInterval=30 -o ServerAliveCountMax=4 ${SSH_TARGET})
source $CODE/helpers.sh
redis_clean() { timeout 60 "${SSH[@]}" "cd ~/db-builds/redis && [ ! -e docker-compose.yml.bak_equal_recall ] && grep -q 'command: \[\"redis-server\", \"--requirepass\", \"${REDIS_PASSWORD}\"\]' docker-compose.yml" 2>/dev/null; }

finalize() {
  [ $FINALIZED = 1 ] && return; FINALIZED=1
  log "===== finalize"
  # on a signal (the client being shut down by the instance stop) do NOT touch the DB server - a "not responding" server
  # is then simply stopping, and restarting it would undo the stop. Resume cleans up instead.
  if [ "${SIGNALLED:-0}" = 1 ]; then log "  interrupted by a signal - DB server left as it is; resume with RESUME=$(basename $OUT)"; return; fi
  if [ "$DRY" != 1 ]; then
    { timeout 30 "${SSH[@]}" true || recover_host; } >/dev/null 2>&1
    [ "$(itype)" = "$HOME_TYPE" ] || set_type $HOME_TYPE || { sleep 120; set_type $HOME_TYPE || log "  WARNING: DB server is NOT $HOME_TYPE"; }
    timeout 300 "${SSH[@]}" "docker ps -q | xargs -r docker stop -t 60; pgrep -f '^./build/ndd' >/dev/null && tmux send-keys -t ndd C-c; true" >> "$LOG" 2>&1
    # ram_disk.py puts the original Milvus data (the kept FLOAT16 10M collection) aside while it works; make sure it is back
    ( cd $RAM && timeout 1800 $PY - <<'PYE'
import ram_disk as rm
for db in ("milvus", "qdrant", "redis", "endee", "vespa"):
    try: print(db, rm.restore(db))
    except Exception as e: print(db, "restore:", repr(e))
PYE
    ) >> "$LOG" 2>&1
    log "  Milvus data folder: $(timeout 60 "${SSH[@]}" 'cd ~/db-builds/milvus && ls -d volumes* 2>/dev/null | tr "\n" " "; sudo du -sh volumes 2>/dev/null | cut -f1')"
    redis_clean || { timeout 120 "${SSH[@]}" "f=~/db-builds/redis/docker-compose.yml; [ -f \$f.bak_equal_recall ] && mv \$f.bak_equal_recall \$f; true" >> "$LOG" 2>&1; }
    redis_clean && log "  Redis default settings verified" || { log "  WARNING: Redis compose NOT back to default - check ~/db-builds/redis"; echo "Redis compose not verified" >> $OUT/WARNINGS.txt; }
    milvus_gc_off_verified >/dev/null 2>&1 || true
  fi
  for sc in 10m 1m; do [ -e $OUT/sweep/$sc/summary.md ] && cat $OUT/sweep/$sc/summary.md; done > $OUT/SUMMARY.md 2>/dev/null; [ -s $OUT/SUMMARY.md ] || echo "no results yet" > $OUT/SUMMARY.md
  log "summary: $OUT/SUMMARY.md"
  log "  DB host: type $(itype) | $(timeout 60 "${SSH[@]}" "docker ps -q | wc -l; df -h / | tail -1" 2>/dev/null | tr '\n' ' ')"
  if [ "$DRY" != 1 ] && [ "${STOP_INSTANCES:-0}" = 1 ]; then
    log "##### done - stopping BOTH instances"; timeout 60 "${SSH[@]}" sync >/dev/null 2>&1; sync
    aws ec2 stop-instances --region $REG --instance-ids $ID $CLIENT_ID >> "$LOG" 2>&1
  else log "##### done - instances NOT stopped ($([ "$DRY" = 1 ] && echo DRY_RUN || echo 'STOP_INSTANCES is not 1'))"; fi
}
trap 'finalize' EXIT
trap 'SIGNALLED=1; log "signal received (e.g. the instance is shutting down) - stopping the current step, then finalizing"; [ -n "$CUR_PG" ] && { kill -TERM -- -$CUR_PG 2>/dev/null; sleep 60; kill -KILL -- -$CUR_PG 2>/dev/null; }; exit 130' TERM INT HUP

# ---- preflight (nothing changed if it fails)
log "##### speed-vs-recall ($SCALES), budget $MAX_HOURS h, DRY_RUN=$DRY, RESUME=${RESUME:-no}, out $OUT"
fail() { log "PREFLIGHT FAILED: $* - nothing was changed"; FINALIZED=1; exit 2; }
for p in "ram_disk[.]py" "filters[.]sh" "hybrid_msmarco[.]py" "hybrid_quora[.]py" "vectordbbench " "milvus_disk_check[.]sh" "tune_ef[.]py" "machine_size[.]sh" "equal_recall_[0-9a-z_]*[.]py"; do
  m=$(ps -eo pid=,stat=,args= | awk '$2 !~ /^Z/' | sed 's/^ *[0-9]* *[A-Za-z+<]* *//' | grep -E -- "$p" | grep -v -E "grep -E|pgrep|ps -eo" | head -2)
  [ -z "$m" ] || fail "another benchmark is running ($p): $(echo "$m" | cut -c1-110 | tr '\n' '|')"; done
[ "$(ps -eo pid=,ppid=,stat=,args= | awk -v me=$$ '$1!=me && $2!=me && $3 !~ /^Z/' | grep -c -E '^ *[0-9]+ +[0-9]+ +[A-Za-z+<]+ +(/bin/)?bash ./speed_vs_recall[.]sh')" = 0 ] || fail "another speed_vs_recall.sh is running"
[ "$(pgrep -fc 'speed_vs_recall[.]py')" = 0 ] || fail "speed_vs_recall.py is already running"
aws sts get-caller-identity >/dev/null 2>&1 || fail "AWS credentials"
for c in "stop-instances --instance-ids $ID $CLIENT_ID" "start-instances --instance-ids $ID" "modify-instance-attribute --instance-id $ID --instance-type {\"Value\":\"r7i.2xlarge\"}"; do
  aws ec2 $c --region $REG --dry-run 2>&1 | grep -q DryRunOperation || fail "no AWS permission for ${c%% *}"; done
timeout 30 "${SSH[@]}" true || { [ -n "$RESUME" ] && [ "$DRY" != 1 ] && recover_host; } || fail "DB host not reachable"
if [ -n "$RESUME" ] && [ "$DRY" != 1 ]; then
  log "  resume: cleaning up what the interrupted run left behind"
  timeout 300 "${SSH[@]}" "docker ps -q | xargs -r docker stop -t 60; pgrep -f '^./build/ndd' >/dev/null && tmux send-keys -t ndd C-c; sleep 20; true" >> "$LOG" 2>&1
  milvus_gc_clean || milvus_gc_off_verified || fail "could not restore Milvus default settings"
  redis_clean || { timeout 120 "${SSH[@]}" "f=~/db-builds/redis/docker-compose.yml; [ -f \$f.bak_equal_recall ] && mv \$f.bak_equal_recall \$f; true" >> "$LOG" 2>&1; redis_clean; } || fail "could not restore the Redis compose file"
  ( cd $RAM && timeout 1800 $PY -c "import ram_disk as rm
for db in ('milvus','qdrant','redis'):
    try: print(db, rm.restore(db))
    except Exception as e: print(db, 'restore:', repr(e))" ) >> "$LOG" 2>&1
  [ "$(itype)" = "$HOME_TYPE" ] || set_type $HOME_TYPE || fail "could not switch the DB server back to $HOME_TYPE"
fi
[ "$(itype)" = "$HOME_TYPE" ] || fail "DB server is $(itype), expected $HOME_TYPE at the start (10M runs on it; it is switched to c7i.2xlarge for 1M)"
[ "$(timeout 60 "${SSH[@]}" 'docker ps -q | wc -l')" = 0 ] || fail "containers are running on the DB host"
timeout 60 "${SSH[@]}" "pgrep -f '^./build/ndd'" >/dev/null && fail "ndd is running on the DB host"
[ "$(dfree)" -ge 120 ] || fail "less than 120 GB free on the DB host ($(dfree) GB)"
[ "$(df -BG --output=avail $HOME | tail -1 | tr -dc 0-9)" -ge 5 ] || fail "less than 5 GB free on the client"
[ "$DRY" = 1 ] || milvus_gc_clean || fail "Milvus is not on its default settings"
[ "$DRY" = 1 ] || redis_clean || fail "Redis compose is not on its default settings"
for D in ${DATASET_DIR}/cohere/cohere_medium_1m ${DATASET_DIR}/cohere/cohere_large_10m; do
  for f in $D/test.parquet $D/neighbors.parquet; do [ -e $f ] || fail "missing $f"; done; done
for db in endee milvus qdrant redis vespa; do
  grep -q "# ---- $db / filter / p0_load " ${RUNS_DIR}/${FILTER_1M_RUN}/commands_$db.txt || fail "recorded 1M load command of $db not found"
  grep -q "# ---- $db / filter / label_50p_s1 " ${RUNS_DIR}/${FILTER_10M_RUN}/commands_$db.txt || fail "recorded 10M command of $db not found"; done
for k in $(cd $RAM && $PY -c "import ram_disk as rm; print(' '.join(rm.S3_KEYS[d] for d in ('endee','milvus','qdrant','redis','vespa')))") milvus/m10m_filter_hnsw_vecfield_fp16_etcd_minio_20261128.tar; do
  aws s3api head-object --bucket ${S3_BUCKET} --key "Other_DB_Backups/dense_10m_filter/$k" >/dev/null 2>&1 || fail "S3 backup missing: $k"; done
$PY -m py_compile $CODE/speed_vs_recall.py $RAM/ram_disk.py ${ENGINE_DIR}/tune_ef.py || fail "syntax error"
for sc in 10m 1m; do DRY_RUN=1 timeout 600 $PY $CODE/speed_vs_recall.py $OUT/preflight_plan_$sc $sc > $OUT/preflight_plan_$sc.log 2>&1 || fail "plan check ($sc) failed - see preflight_plan_$sc.log"; done
[ "$(cat $OUT/preflight_plan_*.log | grep -c 'DRY: PLAN')" = 24 ] || fail "plan check did not list 24 DB/scale/round plans (6 setups x 2 rounds x 2 scales)"
log "  preflight OK: AWS, permissions, DB server $(itype), empty, $(dfree) GB free, Milvus + Redis default settings, ground truth, recorded commands, 6 S3 backups, 24 round plans, scripts"

# ---- the measurement (resumable inside: finished collections are skipped)
budget_ok "speed-vs-recall" || exit 0
for sc in $SCALES; do
  want=$([ $sc = 10m ] && echo r7i.2xlarge || echo c7i.2xlarge)
  { timeout 30 "${SSH[@]}" true || recover_host; } && clean_host || { log "  DB host not ready - stopping"; break; }
  [ "$(itype)" = "$want" ] || set_type $want || { log "  could not switch the DB server to $want - $sc not measured"; continue; }
  { timeout 30 "${SSH[@]}" true || recover_host; } && clean_host || { log "  DB host not ready on $want - stopping"; break; }
  log "== speed-vs-recall at $sc on $(itype): 6 DB setups x 2 rounds x 8 ef x 3 runs"
  for attempt in 1 2 3; do   # exit 4 = the DB server stopped answering: restart it and continue (finished runs are skipped)
    budget_ok "speed-vs-recall $sc attempt $attempt" || break
    run timeout -k 300 $(( T_START + MAX_HOURS * 3600 - 1800 - $(date +%s) )) $PY $CODE/speed_vs_recall.py $OUT/sweep $sc >> "$OUT/c3_$sc.out" 2>&1
    rc=$?; log "  speed-vs-recall $sc exit $rc (attempt $attempt): $(grep -c '' $OUT/sweep/$sc/runs.csv 2>/dev/null | awk '{print $1-1}') runs recorded"
    [ $rc = 4 ] || break
    log "  DB server not answering - restarting it and continuing"; recover_host || break; clean_host || break
  done
  grep -E "=====|restored in|loaded in|ready after|warm-up|FAILED|Redis settings|DB server" $OUT/c3_$sc.out 2>/dev/null | grep -v DRY | cut -c1-200 | sed 's/^/     /' >> "$LOG"
  { timeout 30 "${SSH[@]}" true || recover_host; } >/dev/null 2>&1
done
log "===== all steps finished"
