log() { echo "[$(date '+%F %T')] $*" | tee -a "$LOG"; }
itype() { aws ec2 describe-instances --region $REG --instance-ids $ID --query 'Reservations[0].Instances[0].InstanceType' --output text 2>/dev/null; }
budget_ok() { local left=$(( T_START + MAX_HOURS * 3600 - $(date +%s) )); [ $left -gt 0 ] && return 0; log "  TIME BUDGET ($MAX_HOURS h) used up - skipping: $*"; return 1; }
host_ok() { for _ in $(seq 90); do timeout 30 "${SSH[@]}" true 2>/dev/null && return 0; sleep 10; done; return 1; }
dfree() { timeout 60 "${SSH[@]}" "df -BG --output=avail / | tail -1 | tr -dc 0-9" 2>/dev/null; }
dbsh() { [ "$DRY" = 1 ] && { log "  DRY: db.sh $*"; return 0; }; timeout 1800 "${SSH[@]}" "cd ~/db-builds && ./db.sh $*" >> "$LOG" 2>&1; }
nfail() { grep -c "FAILED" "$1" 2>/dev/null || echo 0; }   # FAILED lines in a run log
stop_inst() {
  aws ec2 stop-instances --region $REG --instance-ids $ID >/dev/null 2>>"$LOG"
  aws ec2 wait instance-stopped --region $REG --instance-ids $ID 2>/dev/null && return 0
  log "  normal stop did not finish - FORCE stop"; aws ec2 stop-instances --force --region $REG --instance-ids $ID >/dev/null 2>>"$LOG"
  aws ec2 wait instance-stopped --region $REG --instance-ids $ID 2>/dev/null || aws ec2 wait instance-stopped --region $REG --instance-ids $ID; }
start_inst() { for attempt in 1 2 3; do
    aws ec2 start-instances --region $REG --instance-ids $ID >/dev/null 2>>"$LOG" && aws ec2 wait instance-running --region $REG --instance-ids $ID && return 0
    log "  start attempt $attempt failed - retrying in 60 s"; sleep 60; done; return 1; }
recover_host() {
  log "  DB host NOT responding - restarting it (same type $(itype))"
  [ "$DRY" = 1 ] && return 0
  stop_inst || { log "  could not stop the DB host"; return 1; }
  start_inst; host_ok || { log "  DB host still unreachable after restart"; return 1; }
  timeout 120 "${SSH[@]}" "docker ps -q | xargs -r docker stop -t 60" >> "$LOG" 2>&1; log "  DB host back"; }
set_type() {
  local want=$1 cur; cur=$(itype)
  log "instance type $cur -> $want"
  [ "$cur" = "$want" ] && { log "  already $want"; return 0; }
  [ "$DRY" = 1 ] && { log "  DRY: stop $ID, modify-instance-attribute $want, start, wait for ssh"; return 0; }
  timeout 60 "${SSH[@]}" "sync" >/dev/null 2>&1
  stop_inst || { log "  stop FAILED"; return 1; }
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
clean_host() {   # before each step: nothing left running, enough disk (else stop the step)
  [ "$DRY" = 1 ] && return 0
  local n f; n=$(timeout 60 "${SSH[@]}" "docker ps -q | wc -l" 2>/dev/null)
  [ "${n:-0}" != 0 ] && { log "  $n container(s) still running - stopping them"; timeout 300 "${SSH[@]}" "docker ps -q | xargs -r docker stop -t 60" >> "$LOG" 2>&1; }
  timeout 60 "${SSH[@]}" "pgrep -f '^./build/ndd' >/dev/null && tmux send-keys -t ndd C-c" >/dev/null 2>&1
  f=$(dfree); [ -z "$f" ] && return 0
  [ "$f" -lt 120 ] && { log "  only $f GB free on the DB host (needs 120) - step SKIPPED"; return 1; }; return 0; }
run() {   # a step in its own process group + DISK WATCHDOG (stopped below $DISK_MIN GB free on the DB host)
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
step_done() { [ -e $OUT/$1.done ] && { log "  $1 already done in this run - skipped"; return 0; }; return 1; }
want() { [[ " $STEPS " == *" $1 "* ]]; }
milvus_gc() {   # temporary Milvus garbage collection 60 s (deletes replaced segment files sooner; data and index unchanged)
  local MC='~/db-builds/milvus'
  if [ "$1" = on ]; then
    timeout 120 "${SSH[@]}" "cd $MC && printf 'dataCoord:\n  gc:\n    interval: 60\n    dropTolerance: 60\n    missingTolerance: 600\n' > user.yaml; [ -f docker-compose.yml.bak_gc ] || cp docker-compose.yml docker-compose.yml.bak_gc; grep -q 'configs/user.yaml' docker-compose.yml || sed -i 's#^      - \${DOCKER_VOLUME_DIRECTORY:-.}/volumes/milvus:/var/lib/milvus\$#&\n      - ./user.yaml:/milvus/configs/user.yaml#' docker-compose.yml; echo milvus GC 60 s on, user.yaml mounts: \$(grep -c user.yaml docker-compose.yml)" >> "$LOG" 2>&1
  else
    timeout 120 "${SSH[@]}" "cd $MC; [ -f docker-compose.yml.bak_gc ] && mv docker-compose.yml.bak_gc docker-compose.yml; rm -f user.yaml; echo milvus default settings, user.yaml mounts: \$(grep -c user.yaml docker-compose.yml)" >> "$LOG" 2>&1
  fi; }

milvus_gc_clean() { timeout 60 "${SSH[@]}" "cd ~/db-builds/milvus && [ ! -e docker-compose.yml.bak_gc ] && [ ! -e user.yaml ] && ! grep -q user.yaml docker-compose.yml" 2>/dev/null; }
milvus_gc_off_verified() {   # put Milvus's default settings back and CHECK it (a hung server made this silently fail)
  [ "$DRY" = 1 ] && return 0
  for i in 1 2 3 4 5; do
    milvus_gc_clean && { log "  Milvus default settings verified"; return 0; }
    { timeout 30 "${SSH[@]}" true || recover_host; } 2>/dev/null; milvus_gc off; sleep 30
  done
  log "  WARNING: could not verify Milvus default settings - check ~/db-builds/milvus by hand"; echo "Milvus GC setting NOT verified" >> $OUT/WARNINGS.txt; return 1; }
# ------------------------------------------------------------------ steps
