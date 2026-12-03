#!/usr/bin/env bash
# Shared functions for the per-database scripts.
#
# One config = one collection with its own name:
#   (safety checks) -> [qdrant/milvus: restart DB for a clean RAM baseline] -> baseline footprint
#   -> p1: load + search (--drop-old --load) -> footprint after load
#   -> p2, p3: search only on the same collection (--skip-drop-old --skip-load)
#   -> Qdrant only: p4, p5 = the same searches over gRPC (--prefer-grpc true) -> footprint after searches
#   -> DELETE the collection (DELETE_AFTER=1, default) so the next config starts clean and nothing is left behind.
# vectordbbench is run from the repo root exactly like a hand-typed command, so result JSONs go to
# vectordb_bench/results/<DB>/ and the log to logs/vectordb_bench.log as usual; copies + per-step logs go to $OUT_DIR.
#
# Safety for unattended runs (all overridable from the environment):
#   STEP_TIMEOUT_LOAD   (s, default 21600 = 6 h)  p1 is killed (whole process group) if it runs longer
#   STEP_TIMEOUT_SEARCH (s, default 1800 = 30 min) same for p2 / p3
#   MIN_FREE_GB         (default 40)  the run stops if the DB host has less free disk than this before a config
#   DELETE_AFTER        (default 1)   delete each collection after its config (0 = keep the last one)

MASTER_LOG="$OUT_DIR/run.log"
STEP_TIMEOUT_LOAD="${STEP_TIMEOUT_LOAD:-21600}"
STEP_TIMEOUT_SEARCH="${STEP_TIMEOUT_SEARCH:-1800}"
MIN_FREE_GB="${MIN_FREE_GB:-40}"
DELETE_AFTER="${DELETE_AFTER:-1}"
RESULTS_ROOT="${RESULTS_DIR_OVERRIDE:-$REPO_DIR/vectordb_bench/results}"   # override only for tests

log()  { echo "$(date '+%F %T') | $*" | tee -a "$MASTER_LOG"; }
dbsh() { ssh -n -o ConnectTimeout=20 "$SSH_TARGET" "cd ~/db-builds && ./db.sh $*"; }
container_of() { case "$1" in milvus) echo milvus-standalone ;; *) echo "$1" ;; esac; }

# Start a database with db.sh and wait (from this client) until it really answers. db.sh itself only waits ~30-120 s,
# which is too short e.g. for Redis reloading a big dump.rdb. Gives up after DB_READY_TIMEOUT seconds (default 180).
start_db() {  # db
  local db=$1 t0 ok=""
  t0=$(date +%s)
  dbsh start "$db" >> "$OUT_DIR/dbsh.log" 2>&1
  while (( $(date +%s) - t0 < ${DB_READY_TIMEOUT:-180} )); do
    case "$db" in
      redis)  "$PY" -c 'import os,redis,sys; redis.Redis(host=sys.argv[1], socket_timeout=5, password=os.environ.get("REDIS_PASSWORD", "${REDIS_PASSWORD}")).ping()' "$DB_HOST" 2>/dev/null && ok=1 ;;
      qdrant) curl -sf -m 5 "http://$DB_HOST:6333/readyz" >/dev/null && ok=1 ;;
      milvus) [ "$(curl -s -m 5 "http://$DB_HOST:9091/healthz")" = OK ] && ok=1 ;;
      vespa)  curl -s -m 5 "http://$DB_HOST:19071/state/v1/health" | grep -q '"up"' && ok=1 ;;
    esac
    [ -n "$ok" ] && break
    sleep 5
  done
  if [ -z "$ok" ]; then
    log "ABORT: $db did not answer within ${DB_READY_TIMEOUT:-180}s after db.sh start (see dbsh.log)"; exit 2
  fi
  log "  $db is up (answered after $(( $(date +%s) - t0 ))s)"
}

fmt_cmd() {  # pretty-print "subcommand --flag value ..." like command.txt
  local lines=("NUM_PER_BATCH=$NUM_PER_BATCH DATASET_LOCAL_DIR=\"$DATASET_LOCAL_DIR\" vectordbbench $1"); shift
  while [ $# -gt 0 ]; do
    if [[ $1 == --* && $# -gt 1 && $2 != --* ]]; then
      if [[ $2 == *" "* ]]; then lines+=("  $1 \"$2\""); else lines+=("  $1 $2"); fi; shift 2
    else lines+=("  $1"); shift; fi
  done
  local n=${#lines[@]} i
  for ((i = 0; i < n; i++)); do
    if ((i < n - 1)); then printf '%s \\\n' "${lines[i]}"; else printf '%s\n' "${lines[i]}"; fi
  done
}

record_environment() {
  {
    echo "run_id: $RUN_ID   started: $(date '+%F %T')"
    echo "case: $CASE_TYPE  k: $K  concurrency: $NUM_CONCURRENCY  duration: ${CONC_DURATION}s  batch: $NUM_PER_BATCH  m/ef_con/ef_search: $M/$EF_CON/$EF_SEARCH  int8_max_abs: $INT8_MAX_ABS"
    echo "timeouts: load ${STEP_TIMEOUT_LOAD}s, search ${STEP_TIMEOUT_SEARCH}s   min free disk: ${MIN_FREE_GB} GB   delete after config: $DELETE_AFTER"
    echo "client: $(hostname) $(hostname -I | awk '{print $1}')   DB host: $DB_HOST"
    echo "repo: $(git -C "$REPO_DIR" rev-parse --short HEAD) on branch $(git -C "$REPO_DIR" branch --show-current) (+ uncommitted client changes, see git diff)"
    "$PY" - <<'PYV'
import importlib.metadata as m
libs = []
for p in ("redis", "pyvespa", "qdrant-client", "pymilvus"):
    try:
        libs.append(f"{p}=={m.version(p)}")
    except Exception:
        libs.append(f"{p}=not installed")
print("client libs:", ", ".join(libs))
PYV
    echo "--- db host:"; ssh -n "$SSH_TARGET" 'nproc; free -g | sed -n 2p; df -h / | tail -1; docker ps --format "{{.Names}} {{.Image}} {{.Status}}"'
  } >> "$OUT_DIR/environment.txt" 2>&1
}

footprint() {  # db collection phase
  local d="$OUT_DIR/$1/$CUR_LABEL"
  "$PY" "$PB_DIR/footprint.py" --db "$1" --collection "$2" --phase "$( [ "$3" = baseline ] && echo baseline || echo loaded )" \
        --out "$d/footprint_$3.json" >> "$d/footprint.log" 2>&1 && log "  footprint $3 saved" || log "  footprint $3 FAILED (see footprint.log)"
}

check_db_alive() {  # db -> logs a warning if the container is not running or was OOM-killed
  if [ "$1" = endee ]; then   # ndd is a plain process (tmux), not a container
    ssh -n "$SSH_TARGET" "pgrep -f '^./build/ndd' >/dev/null" || log "  WARNING: ndd process is not running"; return 0
  fi
  local st; st=$(ssh -n "$SSH_TARGET" "docker inspect -f '{{.State.Status}} oom={{.State.OOMKilled}} restarts={{.RestartCount}}' $(container_of "$1")" 2>&1)
  [[ $st == running\ oom=false* ]] || log "  WARNING: $(container_of "$1") state: $st"
}

run_step() {  # db label collection step mode(load|search) subcommand args...
  local db=$1 label=$2 coll=$3 step=$4 mode=$5; shift 5
  local d="$OUT_DIR/$db/$label"; mkdir -p "$d"
  local tl="${LABEL_PREFIX:-1m}_${db}_${label}_${step}" stage tmo
  if [ "$mode" = load ]; then
    stage=(--drop-old --load); tmo=$STEP_TIMEOUT_LOAD
    # a resume file from an earlier, killed attempt would make vectordbbench skip --drop-old and resume the old load
    rm -f "$REPO_DIR/insert_checkpoint_${coll}.json" "$REPO_DIR/insert_checkpoint_unknown_index.json"
  else
    stage=(--skip-drop-old --skip-load); tmo=$STEP_TIMEOUT_SEARCH
  fi
  local args=("$@" --case-type "$CASE_TYPE" --k "$K" --num-concurrency "$NUM_CONCURRENCY" --concurrency-duration "$CONC_DURATION"
              --concurrency-timeout "$CONC_TIMEOUT" --task-label "$tl" --db-label "${db}_${label}" "${stage[@]}" --search-serial --search-concurrent)
  { echo "# ---- $db / $label / $step   (collection: $coll)"; fmt_cmd "${args[@]}"; echo; } | tee -a "$OUT_DIR/commands_${db}.txt" > "$d/$step.command.txt"
  log "  $step ($mode) started (timeout ${tmo}s)"
  local t0; t0=$(date +%s)
  # own process group (setsid) so a timeout can kill vectordbbench AND its worker processes
  ( cd "$REPO_DIR" && exec env -u RESULTS_LOCAL_DIR ${RESULTS_DIR_OVERRIDE:+RESULTS_LOCAL_DIR="$RESULTS_DIR_OVERRIDE"} \
      NUM_PER_BATCH="$NUM_PER_BATCH" DATASET_LOCAL_DIR="$DATASET_LOCAL_DIR" setsid "$VDBB" "${args[@]}" ) > "$d/$step.log" 2>&1 &
  local pid=$! timed_out=""
  while kill -0 "$pid" 2>/dev/null; do
    sleep 10
    if (( $(date +%s) - t0 >= tmo )); then
      timed_out=1; log "  $step TIMEOUT after ${tmo}s - killing process group $pid"
      kill -TERM -- -"$pid" 2>/dev/null; sleep 30; kill -KILL -- -"$pid" 2>/dev/null; break
    fi
  done
  wait "$pid"; local rc=$?
  [ -n "$timed_out" ] && rc=124
  local res; res=$(ls -t "$RESULTS_ROOT"/*/result_*_"${tl}"_*.json 2>/dev/null | head -1)
  [ -n "$res" ] && [ -z "$timed_out" ] && cp "$res" "$d/$step.result.json"
  # vectordbbench exits 0 and writes an all-zero result when a case fails -> check the content too
  local errs; errs=$(grep -c "search_embedding error\|Serial search failed" "$d/$step.log")
  if [ $rc -ne 0 ] || [ -z "$res" ] || [ -n "$timed_out" ] || grep -q "failed to run\|Please install client" "$d/$step.log" || \
     "$PY" -c 'import json,sys; m=json.load(open(sys.argv[1]))["results"][0]["metrics"]; sys.exit(0 if m["recall"]==0 and m["qps"]==0 else 1)' "$d/$step.result.json"; then
    echo "FAILED rc=$rc" > "$d/$step.status"; log "  $step FAILED (rc=$rc) after $(( $(date +%s) - t0 ))s - see $d/$step.log"; check_db_alive "$db"; return 1
  fi
  echo "ok" > "$d/$step.status"
  [ "$errs" -gt 0 ] && log "  WARNING: $errs failed search calls in $step"
  log "  $step ok after $(( $(date +%s) - t0 ))s -> $(basename "$res")"
  check_db_alive "$db"
}

drop_collection() {  # db collection reason
  "$PY" "$PB_DIR/reset_db.py" --db "$1" --collection "$2" >> "$OUT_DIR/$1/$CUR_LABEL/drop.log" 2>&1
  log "  deleted collection $2 ($3): $(tail -1 "$OUT_DIR/$1/$CUR_LABEL/drop.log")"
  [ "$1" = milvus ] && milvus_free_disk
}

# Milvus removes a dropped collection's files only ~3 h later (dataCoord.gc.dropTolerance=10800 s, checked hourly, and only
# while running), so 1M collections would pile up on disk. After the drop, if Milvus holds NO collections at all, wipe its data
# with db.sh (instant, and the next config starts from an empty Milvus). If anything else is in Milvus, leave it alone.
milvus_free_disk() {
  local left
  left=$("$PY" -c 'from pymilvus import MilvusClient; import sys; print(",".join(MilvusClient(uri=sys.argv[1], timeout=30).list_collections()))' \
         "http://$DB_HOST:19530" 2>>"$OUT_DIR/dbsh.log") || { log "  milvus: could not list collections - data NOT wiped"; return; }
  if [ -n "$left" ]; then
    log "  milvus: other collections present ($left) - data NOT wiped; dropped files are freed by Milvus GC after ~3 h"
    return
  fi
  dbsh wipe milvus >> "$OUT_DIR/dbsh.log" 2>&1
  log "  milvus: no collections left -> data wiped with db.sh (dropped collection's files removed instantly)"
}

run_config() {  # db label collection previous_collection subcommand args...
  local db=$1 label=$2 coll=$3 prev=$4; shift 4
  if [ -n "${DRY_RUN:-}" ]; then   # only check that the command parses; touches no database
    local out rc; out=$(cd /tmp && "$VDBB" "$@" --case-type "$CASE_TYPE" --k "$K" --num-concurrency "$NUM_CONCURRENCY" \
          --concurrency-duration "$CONC_DURATION" --task-label dry --db-label dry --skip-drop-old --skip-load --dry-run 2>&1); rc=$?
    # some DB CLIs print the parsed TaskConfig on --dry-run, Endee prints nothing: success = exit 0 and no usage error
    if [ $rc -eq 0 ] && ! grep -q "^Error:\|^Usage:\|Traceback" <<<"$out"; then echo "  OK   $db/$label ($coll)"; else echo "  FAIL $db/$label (rc=$rc): $(grep -m1 -i "error" <<<"$out")"; fi
    return 0
  fi
  CUR_LABEL=$label
  # resume: re-running with the same RUN_ID skips configs whose passes all finished OK
  local need=(p1_load p2_search p3_search); [ "$db" = qdrant ] && need+=(p4_search_grpc p5_search_grpc)
  local done_all=1 p; for p in "${need[@]}"; do [ "$(cat "$OUT_DIR/$db/$label/$p.status" 2>/dev/null)" = ok ] || done_all=""; done
  if [ -n "$done_all" ]; then log "=== $db / $label already complete in this run - skipped"; return 0; fi
  mkdir -p "$OUT_DIR/$db/$label"
  log "=== $db / $label  (collection $coll)"
  # disk guard: a 1M collection needs several GB and Milvus frees dropped data only after its GC delay
  local free_gb; free_gb=$(ssh -n "$SSH_TARGET" "df -BG --output=avail / | tail -1 | tr -dc 0-9")
  if [ -n "$free_gb" ] && [ "$free_gb" -lt "$MIN_FREE_GB" ]; then
    log "ABORT: only ${free_gb} GB free on the DB host (< ${MIN_FREE_GB} GB); stopping $db and ending the run"
    dbsh stop "$db" >> "$OUT_DIR/dbsh.log" 2>&1; "$PY" "$HERE_1M/collect_dense.py" "$OUT_DIR" >/dev/null 2>&1; exit 3
  fi
  # the previous config's collection should already be gone (DELETE_AFTER); drop it if it is not
  [ -n "$prev" ] && [ "$DELETE_AFTER" != 1 ] && { drop_collection "$db" "$prev" "previous config"; sleep 20; }
  # Qdrant and Milvus do not report per-collection RAM, so RAM = heap + page-cache growth of the container: restart it first
  # (data kept) so the baseline is clean.
  if [ "$db" = qdrant ] || [ "$db" = milvus ]; then
    dbsh stop "$db" >> "$OUT_DIR/dbsh.log" 2>&1; start_db "$db"
    log "  $db restarted for a clean memory baseline"; sleep 15
  fi
  if declare -F pre_config_hook >/dev/null; then pre_config_hook "$db" || { log "  pre-config step failed - skipping $label"; return 0; }; fi
  footprint "$db" "$coll" baseline
  if run_step "$db" "$label" "$coll" p1_load load "$@"; then
    footprint "$db" "$coll" after_load
    run_step "$db" "$label" "$coll" p2_search search "$@"
    run_step "$db" "$label" "$coll" p3_search search "$@"
    if [ "$db" = qdrant ]; then   # same collection, searched again over gRPC: REST (p1-p3, default) vs gRPC (p4, p5)
      run_step "$db" "$label" "$coll" p4_search_grpc search "$@" --prefer-grpc true
      run_step "$db" "$label" "$coll" p5_search_grpc search "$@" --prefer-grpc true
    fi
    footprint "$db" "$coll" after_search
  fi
  [ "$DELETE_AFTER" = 1 ] && { drop_collection "$db" "$coll" "config done"; sleep 10; }
  return 0
}
