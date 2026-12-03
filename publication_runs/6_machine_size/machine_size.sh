#!/usr/bin/env bash
# . Memory-tier test: does each DB's 10M collection run on a smaller machine, and how
# fast? The DB server's instance TYPE is changed (same 8 vCPU, same Intel 4th-gen Xeon, only RAM differs):
#   c7i.2xlarge 16 GB  ->  m7i.2xlarge 32 GB  ->  back to r7i.2xlarge 64 GB (our benchmark server).
# Per tier and DB: the standard RAM-test flow (ram_disk.py run --scale 10m): restore the 10M collection from S3, start, wait until
# ready, cgroup RAM readings, a cold search pass (steady, first pass after start) and TWO warm passes (steady_2, steady_3 = the
# proper measurements, reported separately), disk; restored copy deleted. Each DB has a time cap (a DB that does not fit is
# recorded as such, with the kernel's OOM messages). Endee page-cache check (mincore per file) on every tier incl. 64 GB.
# On 16 GB also: Milvus 1M + Quora disk re-measurement (milvus_disk_check.sh, fresh loads with the recorded commands) and
# the Vespa 1M flush check. On 64 GB also: the Vespa 10M flush check. Then summary + 2 Excel files, then BOTH instances stopped.
#
# GUARDS: preflight checks (nothing is changed if one fails); finalize ALWAYS runs on exit (also after an error or a kill):
# DB server back to r7i.2xlarge, summary + Excel, then both instances stopped (skip the stop with a file machine_size/NO_STOP);
# DB host unreachable after a type change -> that tier is skipped; total time budget MAX_HOURS (default 20) -> remaining steps
# skipped, finalize runs. DRY_RUN=1 walks the whole flow without touching AWS or the DB server (for checking the script).
# usage: nohup setsid ./machine_size.sh > machine_size.out 2>&1 &      (optional: TIERS="c7i.2xlarge" to run one tier)
set -u
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../config.sh"
CODE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; HERE="${RESULTS_DIR}/machine_size"; mkdir -p "$HERE"; DRY=${DRY_RUN:-0}
RESUME=${RESUME:-}   # RESUME=<old run folder>: same run ids, finished steps are skipped, the rest runs again
if [ -n "$RESUME" ]; then OUT=$(cd "$RESUME" && pwd) || { echo "no such run folder: $RESUME"; exit 2; }; else
OUT=$HERE/$([ "$DRY" = 1 ] && echo dryrun || echo run); fi; mkdir -p $OUT; LOG=$OUT/run.log
ID=${DB_INSTANCE_ID}; CLIENT_ID=${CLIENT_INSTANCE_ID}; REG=${AWS_REGION}; H=${DB_HOST}; HOME_TYPE=r7i.2xlarge; AZ=${AWS_AZ}
RAM=${ENGINE_DIR}/ram_disk; PY=${PY}
TIERS=${TIERS:-"c7i.2xlarge m7i.2xlarge"}; MAX_HOURS=${MAX_HOURS:-20}; T_START=$(date +%s); DAY=run; [ -e $OUT/STARTED ] || touch $OUT/STARTED
declare -A CAP16=([endee]=60 [qdrant]=60 [milvus]=45 [vespa]=90 [redis]=45)    # minutes per DB on 16 GB
declare -A CAP32=([endee]=60 [qdrant]=60 [milvus]=60 [vespa]=120 [redis]=60)   # minutes per DB on 32 GB
SSH=(ssh -n -o BatchMode=yes -o ConnectTimeout=20 -o ServerAliveInterval=30 -o ServerAliveCountMax=4 ${SSH_TARGET})
FINALIZED=0
log() { echo "[$(date '+%F %T')] $*" | tee -a "$LOG"; }
itype() { aws ec2 describe-instances --region $REG --instance-ids $ID --query 'Reservations[0].Instances[0].InstanceType' --output text 2>/dev/null; }
budget_ok() { local left=$(( T_START + MAX_HOURS * 3600 - $(date +%s) )); [ $left -gt 0 ] && return 0; log "  TIME BUDGET ($MAX_HOURS h) used up - skipping: $*"; return 1; }
host_ok() { for _ in $(seq 90); do timeout 30 "${SSH[@]}" true 2>/dev/null && return 0; sleep 10; done; return 1; }   # up to 15 min
stop_inst() {   # normal stop; if it is not stopped in 10 min (hung host) -> force stop
  aws ec2 stop-instances --region $REG --instance-ids $ID >/dev/null 2>>"$LOG"
  aws ec2 wait instance-stopped --region $REG --instance-ids $ID 2>/dev/null && return 0
  log "  normal stop did not finish - FORCE stop"; aws ec2 stop-instances --force --region $REG --instance-ids $ID >/dev/null 2>>"$LOG"
  aws ec2 wait instance-stopped --region $REG --instance-ids $ID 2>/dev/null || aws ec2 wait instance-stopped --region $REG --instance-ids $ID; }
start_inst() { for attempt in 1 2 3; do
    aws ec2 start-instances --region $REG --instance-ids $ID >/dev/null 2>>"$LOG" && aws ec2 wait instance-running --region $REG --instance-ids $ID && return 0
    log "  start attempt $attempt failed - retrying in 60 s"; sleep 60; done; return 1; }
recover_host() {   # DB host hung (e.g. memory thrash): restart it with the SAME type, then go on with the next step
  log "  DB host NOT responding - restarting it (same type $(itype))"
  [ "$DRY" = 1 ] && return 0
  stop_inst || { log "  could not stop the DB host"; return 1; }
  start_inst; host_ok || { log "  DB host still unreachable after restart"; return 1; }
  timeout 120 "${SSH[@]}" "docker ps -q | xargs -r docker stop -t 60" >> "$LOG" 2>&1; log "  DB host back"; }
wipe_all() {   # stop every DB and delete ALL test data (10M + 1M names, Milvus volumes); original data is never touched
  log "  wiping all test data on the DB host"
  ( cd $RAM && timeout 3600 $PY - <<'PYE'
import ram_disk as rm
for scale, endee, vp in (("10m", "${NDD_DIR}/data_ram10m", "vespa_ram10m"), ("1m", "${NDD_DIR}/data_ram1m", "vespa_ram1m")):
    rm.SCALE, rm.ENDEE_DATA, rm.VESPA_PROJECT = scale, endee, vp
    for db in ("endee", "qdrant", "milvus", "vespa", "redis"):
        for f in (rm.stop_db, rm.wipe_test_data, rm.restore):
            try: f(db)
            except Exception as e: print("wipe_all", scale, db, f.__name__, repr(e))
PYE
  ) >> "$LOG" 2>&1
  timeout 1800 "${SSH[@]}" "cd ~/db-builds && ./db.sh stop all; ./db.sh wipe milvus; docker volume prune -f" >> "$LOG" 2>&1; }
clean_host() {   # before each step: no containers left from an earlier (crashed) step; enough free disk, else wipe; returns 1 = skip step
  [ "$DRY" = 1 ] && return 0
  local n f; n=$(timeout 60 "${SSH[@]}" "docker ps -q | wc -l" 2>/dev/null)
  [ "${n:-0}" != 0 ] && { log "  $n container(s) still running - stopping them"; timeout 300 "${SSH[@]}" "docker ps -q | xargs -r docker stop -t 60" >> "$LOG" 2>&1; }
  f=$(dfree); [ -z "$f" ] && return 0
  if [ "$f" -lt 150 ]; then log "  only $f GB free before this step (normal: ~317) - cleaning up"; wipe_all; f=$(dfree); log "  now ${f:-?} GB free"; fi
  [ -n "$f" ] && [ "$f" -lt 110 ] && { log "  still only $f GB free - step SKIPPED"; return 1; }; return 0; }
CUR_PG=""
done_already() { [ -e "$1" ] && [ "$1" -nt $OUT/STARTED ] && { log "  already done in this run (resume) - skipped: $2"; return 0; }; return 1; }
dfree() { timeout 60 "${SSH[@]}" "df -BG --output=avail / | tail -1 | tr -dc 0-9" 2>/dev/null; }
run() {   # run a step (own process group) with a DISK WATCHDOG: below $DISK_MIN GB free on the DB host the step is stopped
  if [ "$DRY" = 1 ]; then log "  DRY: $*"; return 0; fi
  setsid "$@" & local p=$! rc; CUR_PG=$p
  ( while kill -0 $p 2>/dev/null; do
      f=$(dfree)
      if [ -n "$f" ] && [ "$f" -lt $DISK_MIN ]; then
        log "  DISK GUARD: only $f GB free on the DB host - stopping this step"; echo "$(date '+%F %T') $f GB: $*" >> $OUT/DISK_GUARD.txt
        kill -TERM -- -$p 2>/dev/null; sleep 600; kill -KILL -- -$p 2>/dev/null; break; fi
      sleep 60; done ) & local w=$!
  wait $p; rc=$?; CUR_PG=""; kill $w 2>/dev/null; wait $w 2>/dev/null; return $rc
}
DISK_MIN=${DISK_MIN:-20}

set_type() {   # stop -> change type -> start -> wait for ssh. On a failed change the old type is started again (returns 1)
  local want=$1 cur; cur=$(itype)
  log "instance type $cur -> $want"
  [ "$cur" = "$want" ] && { log "  already $want"; return 0; }
  [ "$DRY" = 1 ] && { log "  DRY: stop $ID, modify-instance-attribute $want, start, wait for ssh"; return 0; }
  timeout 60 "${SSH[@]}" "sync" >/dev/null 2>&1
  stop_inst \
    || { log "  stop FAILED (state: $(aws ec2 describe-instances --region $REG --instance-ids $ID --query 'Reservations[0].Instances[0].State.Name' --output text))"; return 1; }
  local ok=1
  aws ec2 modify-instance-attribute --region $REG --instance-id $ID --instance-type "{\"Value\": \"$want\"}" 2>>"$LOG" || { log "  modify to $want FAILED - starting again as $cur"; ok=0; }
  if ! start_inst; then
    log "  could not start as $want (AWS capacity?) - going back to $cur"; ok=0
    aws ec2 modify-instance-attribute --region $REG --instance-id $ID --instance-type "{\"Value\": \"$cur\"}" 2>>"$LOG"
    start_inst || { log "  could not start the DB server at all"; return 1; }
  fi
  host_ok || { log "  DB host NOT reachable 15 min after start"; return 1; }
  log "  now: $(itype) | $("${SSH[@]}" 'nproc; free -g | sed -n 2p; df -h / | tail -1' | tr '\n' ' ')"
  [ $ok = 1 ] && [ "$(itype)" = "$want" ]
}

cleanup_db() {   # after a time-capped DB: stop it, delete the restored copy, put its settings back (ram_disk.py helpers)
  ( cd $RAM && timeout 1800 $PY - "$1" <<'E'
import sys, ram_disk as rm
rm.SCALE, rm.READY_MULT = "10m", 4
rm.ENDEE_DATA, rm.VESPA_PROJECT = "${NDD_DIR}/data_ram10m", "vespa_ram10m"
db = sys.argv[1]
for f in (rm.stop_db, rm.wipe_test_data, rm.restore):
    try: f(db)
    except Exception as e: print("cleanup", f.__name__, repr(e))
E
  ) >> "$LOG" 2>&1; }

run_tier() {   # $1 instance type, $2 GB label
  local type=$1 gb=$2 rid=ram10m_${1%%.*}_${2}g_$DAY; local -n CAP=CAP$gb
  budget_ok "tier $type" || return 1
  set_type $type || { log "  could not switch to $type (or host unreachable) - tier skipped"; return 1; }
  log "===== tier $type ($gb GB): run id $rid"
  for db in endee qdrant milvus vespa redis; do
    budget_ok "$db on $gb GB" || return 1
    host_ok || recover_host || { log "  DB host unreachable - rest of tier $type skipped"; return 1; }
    clean_host || continue
    local t0 since rc; t0=$(date +%s); since=$(timeout 60 "${SSH[@]}" "date '+%F %T'" 2>/dev/null)
    log "  -- $db (cap ${CAP[$db]} min)"
    run bash -c "cd $RAM && RAM_EXTRA_WARM_PASS=1 timeout -k 120 $((CAP[$db] * 60)) $PY ram_disk.py run --scale 10m --dbs $db --run-id $rid >> $OUT/ram_${gb}g.out 2>&1"
    rc=$?
    { [ $rc = 124 ] || [ $rc = 137 ]; } && log "     TIME CAP reached (${CAP[$db]} min)"
    if [ $rc != 0 ]; then timeout 30 "${SSH[@]}" true 2>/dev/null || recover_host; log "     cleaning up $db"; cleanup_db $db; fi
    log "     $db: exit $rc after $(( ($(date +%s) - t0) / 60 )) min; DONE=$( [ -e ${RESULTS_DIR}/ram_and_disk/$rid/$db/DONE ] && echo yes || echo no )"
    [ -n "$since" ] && timeout 120 "${SSH[@]}" "sudo journalctl -k --since '$since' --no-pager 2>/dev/null | grep -iE 'out of memory|oom-kill|killed process' | tail -5" > "$OUT/oom_${gb}g_$db.txt" 2>/dev/null
    [ -s "$OUT/oom_${gb}g_$db.txt" ] && log "     kernel OOM messages: $(head -2 "$OUT/oom_${gb}g_$db.txt" | cut -c1-200 | tr '\n' ' ')"
    grep -E "FAILED|ready after|disk " "${RESULTS_DIR}/ram_and_disk/$rid/run.log" 2>/dev/null | tail -3 | sed 's/^/     /' >> "$LOG"
  done
  ! done_already $HERE/pagecache_${type%%.*}_${gb}g/pagecache.json "Endee page-cache $gb GB" && budget_ok "Endee page-cache check" && { host_ok || recover_host; } && clean_host && {
    log "  -- Endee page-cache check on $gb GB"
    run timeout -k 120 3600 $PY $CODE/page_cache_check.py ${type%%.*}_${gb}g >> "$OUT/pagecache_${gb}g.out" 2>&1 || { log "  step failed (exit $?) - cleaning up"; wipe_all; }
    grep -E "cgroup:|all files|file " "$OUT/pagecache_${gb}g.out" 2>/dev/null | tail -8 | sed 's/^/     /' >> "$LOG"; }
  if [ "$gb" = 16 ]; then
    ! { [ -n "$RESUME" ] && [ $(ls $OUT/milvus_disk_1m/footprint_*.json 2>/dev/null | wc -l) -ge 18 ] && log "  Milvus 1M: all 18 measured - skipped"; } && budget_ok "Milvus 1M + Quora disk" && { host_ok || recover_host; } && clean_host && {
      log "  -- Milvus 1M + Quora disk re-measurement (c7i.2xlarge, as the original 1M runs)"
      run timeout -k 300 $((330 * 60)) env MAX_MIN=300 $CODE/milvus_disk_check.sh "$OUT/milvus_disk_1m" >> "$OUT/milvus_disk_1m.out" 2>&1 || { log "  step failed (exit $?) - cleaning up"; wipe_all; }
      grep -E "LIVE|SKIPPED|##### done" "$OUT/milvus_disk_1m/run.log" 2>/dev/null | cut -c1-170 | sed 's/^/     /' >> "$LOG"; }
    ! done_already $HERE/vespa_flush_1m_c7i_16g/result.json "Vespa 1M flush" && budget_ok "Vespa 1M flush check" && { host_ok || recover_host; } && clean_host && {
      log "  -- Vespa 1M disk before / after a forced flush"
      run timeout -k 120 7200 $PY $CODE/vespa_flush_check.py 1m c7i_16g >> "$OUT/vespa_flush_1m.out" 2>&1 || { log "  step failed (exit $?) - cleaning up"; wipe_all; }
      grep -E "before_flush|after_flush|FAILED" "$OUT/vespa_flush_1m.out" 2>/dev/null | cut -c1-230 | sed 's/^/     /' >> "$LOG"; }
  fi
}

finalize() {   # ALWAYS runs on exit: back to r7i, 64 GB checks (only after a normal run), summary + Excel, stop both instances
  [ $FINALIZED = 1 ] && return; FINALIZED=1
  local normal=${1:-0}
  log "===== finalize (normal end: $normal)"
  if [ "$(itype)" != "$HOME_TYPE" ]; then
    set_type $HOME_TYPE || { log "  retrying the switch back to $HOME_TYPE in 2 min"; sleep 120; set_type $HOME_TYPE || log "  WARNING: DB server is NOT $HOME_TYPE - change it by hand"; }
  fi
  if [ "$normal" = 1 ] && { host_ok || recover_host; }; then
    ! done_already $HERE/pagecache_r7i_64g/pagecache.json "Endee page-cache 64 GB" && budget_ok "Endee page-cache check 64 GB" && clean_host && { log "-- Endee page-cache check on 64 GB ($HOME_TYPE)"
      run timeout -k 120 3600 $PY $CODE/page_cache_check.py r7i_64g >> "$OUT/pagecache_64g.out" 2>&1 || { log "  step failed (exit $?) - cleaning up"; wipe_all; }
      grep -E "cgroup:|all files|file " "$OUT/pagecache_64g.out" 2>/dev/null | tail -8 | sed 's/^/     /' >> "$LOG"; }
    ! done_already $HERE/vespa_flush_10m_r7i_64g/result.json "Vespa 10M flush" && budget_ok "Vespa 10M flush check" && clean_host && { log "-- Vespa 10M disk before / after a forced flush ($HOME_TYPE, restored from S3)"
      run timeout -k 120 7200 $PY $CODE/vespa_flush_check.py 10m r7i_64g >> "$OUT/vespa_flush_10m.out" 2>&1 || { log "  step failed (exit $?) - cleaning up"; wipe_all; }
      grep -E "before_flush|after_flush|FAILED" "$OUT/vespa_flush_10m.out" 2>/dev/null | cut -c1-230 | sed 's/^/     /' >> "$LOG"; }
  fi
  timeout 600 $PY $CODE/summarize.py "$OUT" >> "$LOG" 2>&1 || log "summary FAILED"
  [ "$DRY" = 1 ] || { [ -s $OUT/DISK_GUARD.txt ] && wipe_all; timeout 300 "${SSH[@]}" "docker ps -q | xargs -r docker stop -t 60" >> "$LOG" 2>&1; }
  log "  DB host: type $(itype) | $(timeout 60 "${SSH[@]}" "docker ps -q | wc -l; df -h / | tail -1" 2>/dev/null | tr '\n' ' ')"
  if [ "$DRY" = 1 ] || [ "${STOP_INSTANCES:-0}" != 1 ]; then
    log "##### done - instances NOT stopped ($([ "$DRY" = 1 ] && echo DRY_RUN || echo 'STOP_INSTANCES is not 1'))"; return; fi
  log "##### done - DB server $(itype); stopping BOTH instances"
  timeout 60 "${SSH[@]}" sync >/dev/null 2>&1; sync
  aws ec2 stop-instances --region $REG --instance-ids $ID $CLIENT_ID >> "$LOG" 2>&1
}
trap 'finalize 0' EXIT
trap 'log "signal received - stopping the current step, then finalizing"; [ -n "$CUR_PG" ] && { kill -TERM -- -$CUR_PG 2>/dev/null; sleep 60; kill -KILL -- -$CUR_PG 2>/dev/null; }; exit 130' TERM INT HUP

# ---------------- preflight: nothing is changed if any check fails ----------------
log "##### memory-tier test: tiers [$TIERS], then back to $HOME_TYPE (budget $MAX_HOURS h, DRY_RUN=$DRY)"
fail() { log "PREFLIGHT FAILED: $* - nothing was changed"; FINALIZED=1; exit 2; }
for p in "ram_disk[.]py" "filters[.]sh" "hybrid_msmarco[.]py" "hybrid_quora[.]py" "vectordbbench " "milvus_disk_check[.]sh" "vespa_flush_check[.]py" "speed_vs_recall[.]sh"; do
  pgrep -f "$p" >/dev/null && fail "another benchmark is running ($p)"
done
aws sts get-caller-identity >/dev/null 2>&1 || fail "AWS credentials"
if [ -n "$RESUME" ]; then log "RESUMING $OUT (run ids *_$DAY; DBs with DONE and finished checks are skipped)"
  [ "$(itype)" = "$HOME_TYPE" ] || echo " $TIERS " | grep -q " $(itype) " || fail "DB server is $(itype), expected $HOME_TYPE or a tier type"
  timeout 30 "${SSH[@]}" true 2>/dev/null || [ "$DRY" = 1 ] || recover_host || fail "DB host not reachable"
  [ "$DRY" = 1 ] || { timeout 300 "${SSH[@]}" "docker ps -q | xargs -r docker stop -t 60" >/dev/null 2>&1; wipe_all; }
else [ "$(itype)" = "$HOME_TYPE" ] || fail "DB server is $(itype), expected $HOME_TYPE"; fi
offers=$(aws ec2 describe-instance-type-offerings --region $REG --location-type availability-zone --filters Name=location,Values=$AZ --query 'InstanceTypeOfferings[].InstanceType' --output text)
for t in $TIERS $HOME_TYPE; do echo "$offers" | grep -qw "$t" || fail "$t not offered in $AZ"; done
for c in "stop-instances --instance-ids $ID $CLIENT_ID" "start-instances --instance-ids $ID" "modify-instance-attribute --instance-id $ID --instance-type {\"Value\":\"c7i.2xlarge\"}"; do
  aws ec2 $c --region $REG --dry-run 2>&1 | grep -q DryRunOperation || fail "no AWS permission for ${c%% *}"
done
"${SSH[@]}" true || fail "DB host not reachable"
[ "$("${SSH[@]}" "docker ps -q | wc -l")" = 0 ] || fail "containers are running on the DB host"
"${SSH[@]}" "pgrep -f '^./build/ndd'" >/dev/null && fail "ndd is running on the DB host"
[ "$("${SSH[@]}" "df -BG --output=avail / | tail -1 | tr -dc 0-9")" -ge 150 ] || fail "less than 150 GB free on the DB host"
[ "$(df -BG --output=avail $HOME | tail -1 | tr -dc 0-9)" -ge 5 ] || fail "less than 5 GB free on the client"
for k in $(cd $RAM && $PY -c "import ram_disk as r; print(' '.join(r.S3_KEYS.values()))"); do
  aws s3api head-object --bucket ${S3_BUCKET} --key "Other_DB_Backups/dense_10m_filter/$k" >/dev/null 2>&1 || fail "S3 backup missing: $k"
done
for f in ${DATASET_DIR}/cohere/cohere_medium_1m ${DATASET_DIR}/cohere/cohere_large_10m/test.parquet \
         ${DATASET_DIR}/cohere/cohere_large_10m/neighbors.parquet ${HYBRID_DATA_DIR}/beir_quora \
         $PY $XPY ${VDBB}; do [ -e "$f" ] || fail "missing $f"; done
for f in $CODE/page_cache_check.py $CODE/vespa_flush_check.py $CODE/summarize.py $RAM/ram_disk.py \
         ${ENGINE_DIR}/footprint.py; do $PY -m py_compile "$f" || fail "syntax error in $f"; done
bash -n $CODE/milvus_disk_check.sh || fail "syntax error in milvus_disk_check.sh"
log "  preflight OK: AWS, instance types, permissions, DB host empty + $("${SSH[@]}" "df -h / | tail -1 | awk '{print \$4}'") free, S3 backups, datasets, scripts"

# ---------------- the run ----------------
for t in $TIERS; do
  case $t in c7i.2xlarge) run_tier c7i.2xlarge 16 ;; m7i.2xlarge) run_tier m7i.2xlarge 32 ;; *) log "unknown tier $t" ;; esac
done
finalize 1
