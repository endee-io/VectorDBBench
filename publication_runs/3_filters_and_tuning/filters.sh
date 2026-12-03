#!/usr/bin/env bash
# Filter benchmark int + label filters, best precision per DB, default config, top_k 30.
#   Cohere 1M 768-D, m 16, ef_con 128, ef_search 128, concurrency 16, 30 s concurrent search, k 30.
#   Per DB:  clean start -> baseline footprint
#            -> p0_load: ONE load with a label-filter case (vectors + id + label), its search = label 1 % (not counted)
#            -> footprint after_load
#            -> search only, same collection: every label rate and every int rate, REPS passes each
#            -> Vespa only: the same searches again with query-time filter tuning ("tuned_" steps)
#            -> footprint after_search -> stop (docker DBs wiped, Endee collection KEPT, ndd stopped)
#   VectorDBBench filters:
#     label: label == label_<p>   (p = share of documents that MATCH: 0.1 % ... 50 %)
#     int:   id >= N * filter_rate (filter_rate = share of documents FILTERED OUT: 1 % -> 99 % match, 99.9 % -> 0.1 % match)
#   Steps are resumable: re-run with the same RUN_ID and finished steps (status ok) are skipped.
#   Env: DBS (default "endee milvus qdrant vespa redis"), REPS (2), LABEL_RATES, INT_RATES, DSET (dataset), SUFFIX (collection
#        name suffix), CONC_DURATION (30). SMOKE=1 = quick end-to-end check on Cohere 100K (1 rate each, 1 pass, 5 s).
set -uo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../engine/settings.sh"
export K=30 NUM_CONCURRENCY=16 M=16 EF_CON=128 EF_SEARCH=128
if [ -n "${SMOKE:-}" ]; then
  DSET="${DSET:-Small Cohere (768dim, 100K)}"; SUFFIX="${SUFFIX:-_smoke}"; REPS="${REPS:-1}"
  LABEL_RATES="${LABEL_RATES:-0.02}"; INT_RATES="${INT_RATES:-0.99}"; export CONC_DURATION="${SMOKE_DURATION:-5}"
  SIZE=100k
elif [ "${SCALE:-1m}" = 10m ]; then
  # Cohere 10M: filter rates, dense case on the same label-loaded collection, longer limits
  DSET="${DSET:-Large Cohere (768dim, 10M)}"; SUFFIX="${SUFFIX:-}"; REPS="${REPS:-2}"
  LABEL_RATES="${LABEL_RATES:-0.5 0.2 0.1 0.05 0.02 0.01 0.002 0.001}"; INT_RATES="${INT_RATES:-0.01 0.5 0.8 0.99}"
  DENSE_CASE="${DENSE_CASE-Performance768D10M}"
  export STEP_TIMEOUT_LOAD="${STEP_TIMEOUT_LOAD:-43200}" STEP_TIMEOUT_SEARCH="${STEP_TIMEOUT_SEARCH:-5400}"
  export NDD_STOP_WAIT="${NDD_STOP_WAIT:-3600}"          # ndd saves the 10M graph when it stops
  # startup of a 10M collection (Redis re-index, Qdrant / Vespa loading from disk) can take long: up to 2 h in total,
  # up to 90 min of "still starting" errors, and 30 min of an unchanged incomplete count before it is called incomplete
  READY_ITER="${READY_ITER:-1440}"; MILVUS_LOAD_TIMEOUT="${MILVUS_LOAD_TIMEOUT:-3600}"
  READY_ERR_ITER="${READY_ERR_ITER:-1080}"; READY_STABLE_ITER="${READY_STABLE_ITER:-360}"
  # first "does the DB answer at all" check (lib.sh start_db, default 180 s): Redis answers LOADING while it reloads
  # its 10M dump (~40 min), Qdrant /readyz only after loading -> allow 90 min
  export DB_READY_TIMEOUT="${DB_READY_TIMEOUT:-5400}"
  SIZE=10m; export LABEL_PREFIX=10m       # task labels / result file names start with 10m_
else
  DSET="${DSET:-Medium Cohere (768dim, 1M)}"; SUFFIX="${SUFFIX:-}"; REPS="${REPS:-2}"
  LABEL_RATES="${LABEL_RATES:-0.001 0.002 0.01 0.02 0.05 0.1 0.2 0.5}"; INT_RATES="${INT_RATES:-0.01 0.1 0.5 0.8 0.9 0.99 0.999}"
  SIZE=1m
fi
DBS="${DBS:-endee milvus qdrant vespa redis}"
mkdir -p "$OUT_DIR"; source "$HERE_1M/lib.sh"
# Redis keeps its data in RAM and is stopped with a 10 s timeout: save synchronously BEFORE any stop that includes Redis,
# so a later restart (phase 2, resume) finds all documents (a 1M dump can take longer than the stop timeout)
dbsh() {
  if [ "${1:-}" = stop ] && { [ "${2:-}" = all ] || [ "${2:-}" = redis ]; }; then
    ssh -n -o ConnectTimeout=20 "$SSH_TARGET" 'docker ps --format "{{.Names}}" | grep -qx redis && timeout 3600 docker exec redis redis-cli SAVE' >> "$OUT_DIR/dbsh.log" 2>&1
  fi
  ssh -n -o ConnectTimeout=20 "$SSH_TARGET" "cd ~/db-builds && ./db.sh $*"
}
export DELETE_AFTER=0
export STEP_TIMEOUT_SEARCH="${STEP_TIMEOUT_SEARCH:-1800}" STEP_TIMEOUT_LOAD="${STEP_TIMEOUT_LOAD:-7200}"
export ENDEE_URL="http://$DB_HOST:8080/api/v2"; export ENDEE_TOKEN="${ENDEE_TOKEN:-${ENDEE_TOKEN}}"
# Vespa query-time tuning for the comparison run (Vespa defaults: approximate 0.02, filter-first 0.2, exploration 0.01):
#   approximate-threshold 0.05 -> filters matching <= 5 % of the documents are searched exactly (brute force over the matches)
#   filter-first-exploration 0.3 -> filter-first explores more of the graph (better recall at selective filters)
VESPA_TUNED=(--approximate-threshold 0.05 --filter-first-exploration 0.3)

pct_name() { awk -v r="$1" 'BEGIN{p=r*100; if (p>=1 && p==int(p)) printf "%dp", p; else printf "%.1fp", p}'; }

# DB -> collection, sub-command and flags (best precision of each DB, default HNSW config)
db_def() {
  case "$1" in
    endee)  COLL="e${SIZE}_int16_labels${SUFFIX}"; SUB=endee
            # an interrupted load leaves a partial collection, which is never deleted: the reload then goes to a new name,
            # remembered here so every later step and a later resume use the same collection
            local cf="$OUT_DIR/endee/filter${SUFFIX}/collection.txt"; [ -s "$cf" ] && COLL=$(cat "$cf")
            FLAGS=(--token "$ENDEE_TOKEN" --region location --base-url "$ENDEE_URL" --collection-name "$COLL"
                   --m "$M" --ef-con "$EF_CON" --ef-search "$EF_SEARCH" --space-type cosine --precision int16) ;;
    # MILVUS_DTYPE (): vector field type, default bfloat16 (all recorded runs); float16 / float32 for the 10M check
    milvus) local mdt="${MILVUS_DTYPE:-bfloat16}" mtag
            case "$mdt" in bfloat16) mtag=bf16 ;; float16) mtag=fp16 ;; float32) mtag=fp32 ;; *) mtag=$mdt ;; esac
            COLL="m${SIZE}_filter_hnsw_vecfield_${mtag}${SUFFIX}"; SUB=milvushnsw
            FLAGS=(--uri "http://$DB_HOST:19530" --collection-name "$COLL" --m "$M" --ef-construction "$EF_CON"
                   --ef-search "$EF_SEARCH" --vector-dtype "$mdt") ;;
    qdrant) COLL="q${SIZE}_filter_turbo16${SUFFIX}"; SUB=qdrantlocal
            FLAGS=(--url "http://$DB_HOST:6333" --collection-name "$COLL" --m "$M" --ef-construct "$EF_CON"
                   --hnsw-ef "$EF_SEARCH" --datatype turbo16 --prefer-grpc true) ;;
    vespa)  COLL="v${SIZE}_filter_bfloat16${SUFFIX}"; SUB=vespa
            FLAGS=(--uri "http://$DB_HOST" --port 8080 --config-port 19071 --collection-name "$COLL" --m "$M"
                   --ef-construction "$EF_CON" --ef-search "$EF_SEARCH" --quantization bfloat16 --label-field) ;;
    redis)  COLL="r${SIZE}_filter_float16${SUFFIX}"; SUB=redis
            FLAGS=(--host "$DB_HOST" --port 6379 --password ${REDIS_PASSWORD} --no-ssl --cmd --collection-name "$COLL" --m "$M"
                   --ef-construction "$EF_CON" --ef-runtime "$EF_SEARCH" --vector-type FLOAT16) ;;
  esac
}

stop_ndd() {
  local pid; pid=$(ssh -n "$SSH_TARGET" "pgrep -f '^./build/ndd' | head -1")
  [ -z "$pid" ] && return 0
  ssh -n "$SSH_TARGET" "tmux send-keys -t ${ENDEE_TMUX_SESSION:-ndd} C-c"
  for _ in $(seq "${NDD_STOP_WAIT:-120}"); do ssh -n "$SSH_TARGET" "kill -0 $pid 2>/dev/null" || { log "  ndd stopped (pid $pid)"; return 0; }; sleep 1; done
  log "  WARNING: ndd (pid $pid) still running ${NDD_STOP_WAIT:-120}s after Ctrl-C"; return 1
}

ram_check() {  # label: log the DB host's memory with nothing running (no containers, ndd stopped)
  local info used cont ndd
  info=$(ssh -n "$SSH_TARGET" 'free -m | awk "/^Mem:/{print \$2, \$3, \$7}"; docker ps -q | wc -l; pgrep -f "^./build/ndd" >/dev/null && echo running || echo stopped' 2>/dev/null | tr '\n' ' ')
  set -- $info; used=${2:-0}; cont=${4:-?}; ndd=${5:-?}
  if [ "$cont" = 0 ] && [ "$ndd" = stopped ] && [ "${used:-99999}" -lt "${RAM_CLEAN_MB:-4000}" ]; then
    log "  RAM check: CLEAN - used ${used} MiB of ${1} MiB, available ${3} MiB, containers 0, ndd stopped"
  else
    log "  RAM check: WARNING - used ${used} MiB (limit ${RAM_CLEAN_MB:-4000}), containers ${cont}, ndd ${ndd}"
  fi
  echo "$(date '+%F %T') $info" >> "$OUT_DIR/ram_checks.txt"
}

endee_exists() {  # 0 = the collection already exists in ndd (then it is NEVER touched)
  "$PY" - "$1" <<'PY' 2>/dev/null
import os, sys, endee
nd = endee.Endee(token=os.environ["ENDEE_TOKEN"]); nd.set_base_url(os.environ["ENDEE_URL"])
try:
    nd.get_collection(sys.argv[1]); sys.exit(0)
except Exception:
    sys.exit(1)
PY
}

done_ok() { [ "$(cat "$OUT_DIR/$1/$CUR_LABEL/$2.status" 2>/dev/null)" = ok ]; }

db_healthy() {  # does the DB answer right now?
  case "$1" in
    endee)  curl -sf -m 5 "http://$DB_HOST:8080/api/v2/health" >/dev/null ;;
    redis)  "$PY" -c 'import os,redis,sys; redis.Redis(host=sys.argv[1], socket_timeout=5, password=os.environ.get("REDIS_PASSWORD", "${REDIS_PASSWORD}")).ping()' "$DB_HOST" 2>/dev/null ;;
    qdrant) curl -sf -m 5 "http://$DB_HOST:6333/readyz" >/dev/null ;;
    milvus) [ "$(curl -s -m 5 "http://$DB_HOST:9091/healthz")" = OK ] ;;
    vespa)  curl -s -m 5 "http://$DB_HOST:19071/state/v1/health" | grep -q '"up"' && curl -s -m 5 "http://$DB_HOST:8080/state/v1/health" | grep -q '"up"' ;;
  esac
}

host_up() { ssh -n -o ConnectTimeout=10 -o BatchMode=yes "$SSH_TARGET" true 2>/dev/null; }

wait_host() {  # wait (max 60 min) until the DB host answers over ssh
  local i; for i in $(seq 360); do ssh -n -o ConnectTimeout=10 -o BatchMode=yes "$SSH_TARGET" true 2>/dev/null && return 0; sleep 10; done
  return 1
}

bring_up() {  # (re)start DB $1 with its kept data and make the WHOLE collection searchable; nothing is wiped
  local db=$1
  if [ "$db" = endee ]; then
    dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1; log "  $("$HERE_1M/endee_tmux.sh" restart 2>&1)"
  else
    stop_ndd; dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1
    ( start_db "$db" ) || { log "  $db did not start"; return 1; }; sleep 20
    if [ "$db" = milvus ]; then
      "$PY" -c 'from pymilvus import MilvusClient; import sys; c=MilvusClient(uri=sys.argv[1], timeout=int(sys.argv[3])); c.load_collection(sys.argv[2]); print("milvus load_state:", c.get_load_state(sys.argv[2]))' \
            "http://$DB_HOST:19530" "$COLL" "${MILVUS_LOAD_TIMEOUT:-900}" >> "$OUT_DIR/dbsh.log" 2>&1 || { log "  milvus: load_collection failed"; return 1; }
    fi
  fi
  wait_ready "$db"
}

wait_ready() {  # after a (re)start: wait until the WHOLE collection is searchable (all documents), max 30 min
  local db=$1 n; case "$SIZE" in 10m) n=10000000 ;; 1m) n=1000000 ;; *) n=100000 ;; esac
  local t0r; t0r=$(date +%s)
  READY_ITER="${READY_ITER:-360}" READY_ERR_ITER="${READY_ERR_ITER:-120}" READY_STABLE_ITER="${READY_STABLE_ITER:-24}" \
    "$PY" - "$db" "$DB_HOST" "$COLL" "$n" >> "$OUT_DIR/dbsh.log" 2>&1 <<'PY'
import json, os, sys, time, urllib.request
db, host, coll, n = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
def get(url, body=None):
    req = urllib.request.Request(url, data=json.dumps(body).encode() if body else None, headers={"Content-Type": "application/json"})
    return json.load(urllib.request.urlopen(req, timeout=30))
last, prev, same = "", None, 0
missing_or_err = [0, ""]
def stable_incomplete(count):   # same incomplete count for 2 minutes -> the data is not coming back
    global prev, same
    same = same + 1 if count == prev else 0
    prev = count
    return same >= int(os.environ.get("READY_STABLE_ITER", "24"))
for _ in range(int(os.environ.get("READY_ITER", "360"))):
    try:
        if db == "vespa":   # content node done loading: full coverage and every document visible to a query
            r = get(f"http://{host}:8080/search/", {"yql": f"select id from {coll} where true", "hits": 0, "timeout": "20s"})["root"]
            if "errors" in r:   # content node still starting ("Backend communication error"): not an incomplete collection
                raise RuntimeError(f"vespa starting: {str(r['errors'])[:120]}")
            cnt, cov = r["fields"]["totalCount"], r.get("coverage", {})
            last = f"documents {cnt}/{n}, coverage {cov.get('coverage')} full={cov.get('full')}"
            if cnt >= n and cov.get("full", False):
                print(f"vespa ready: {last}"); sys.exit(0)
            if cov.get("full", False) and stable_incomplete(cnt):
                break
        elif db == "qdrant":
            r = get(f"http://{host}:6333/collections/{coll}")["result"]
            last = f"points {r.get('points_count')}/{n}, indexed {r.get('indexed_vectors_count')}, status {r.get('status')}"
            if (r.get("points_count") or 0) >= n and r.get("status") == "green":
                print(f"qdrant ready: {last}"); sys.exit(0)
            if r.get("status") == "green" and stable_incomplete(r.get("points_count")):
                break
        elif db == "milvus":
            from pymilvus import MilvusClient
            c = MilvusClient(uri=f"http://{host}:19530", timeout=60)
            st = str(c.get_load_state(coll).get("state"))
            cnt = c.query(coll, filter="", output_fields=["count(*)"])[0]["count(*)"] if "Loaded" in st else 0
            last = f"load state {st}, rows {cnt}/{n}"
            if "Loaded" in st and cnt >= n:
                print(f"milvus ready: {last}"); sys.exit(0)
            if "Loaded" in st and stable_incomplete(cnt):
                break
        elif db == "redis":
            import redis
            i = redis.Redis(host=host, password=os.environ.get("REDIS_PASSWORD", "${REDIS_PASSWORD}")).ft(coll).info()
            last = f"num_docs {i.get('num_docs')}/{n}, indexing {i.get('indexing')}, percent {i.get('percent_indexed')}"
            if int(i.get("num_docs", 0)) >= n and int(i.get("indexing", 0)) == 0 and float(i.get("percent_indexed", 0)) >= 1:
                print(f"redis ready: {last}"); sys.exit(0)
            if int(i.get("indexing", 0)) == 0 and stable_incomplete(int(i.get("num_docs", 0))):
                break
        elif db == "endee":   # ndd opens a collection on first use; ready when it answers for this collection
            import endee
            nd = endee.Endee(token=os.environ.get("ENDEE_TOKEN", "${ENDEE_TOKEN}")); nd.set_base_url(f"http://{host}:8080/api/v2")
            nd.get_collection(coll); print("endee ready"); sys.exit(0)
    except Exception as e:
        last = f"waiting: {str(e)[:160]}"
        msg = str(e).lower()
        # the collection / index does not exist (data lost): give it 2 min, then report not ready
        if any(k in msg for k in ("index not found", "no such index", "unknown index", "collection not found",
                                  "not found: collection", "doesn't exist", "does not exist", "not exist")):
            if stable_incomplete("missing"):
                break
        else:                       # any other error (still starting up): allow up to 10 min of the same error
            missing_or_err[0] = missing_or_err[0] + 1 if missing_or_err[1] == msg[:60] else 0
            missing_or_err[1] = msg[:60]
            if missing_or_err[0] >= int(os.environ.get("READY_ERR_ITER", "120")):
                break
    time.sleep(5)
print(f"{db} NOT READY (incomplete collection): {last}"); sys.exit(1)
PY
  local rc=$?
  log "  $db $(tail -1 "$OUT_DIR/dbsh.log")  (startup wait $(( ($(date +%s) - t0r) / 60 )) min)"
  echo "$(date '+%F %T') $db $COLL rc=$rc wait_s=$(( $(date +%s) - t0r ))" >> "$OUT_DIR/startup_times.txt"
  return $rc
}

warmup() {  # one unrecorded pass after a (re)start: the first queries only warm caches (not in the tables)
  step_once "$1" "w0_warmup_$(date +%m%d_%H%M%S)" search LabelFilterPerformanceCase --label-percentage 0.5
}

step_once() {
  local db=$1 st=$2 mode=$3 ct=$4; shift 4
  CASE_TYPE="$ct" run_step "$db" "$CUR_LABEL" "$COLL" "$st" "$mode" "$SUB" "${FLAGS[@]}" "$@" --dataset-with-size-type "$DSET"
}

step_clean() {  # a pass that "succeeded" while the DB went away (or with many failed calls) holds partial numbers
  local f="$OUT_DIR/$1/$CUR_LABEL/$2" n
  n=$(grep -c "search_embedding error" "$f.log" 2>/dev/null); n=${n:-0}
  if [ "$n" -gt 100 ] || ! db_healthy "$1"; then
    echo "FAILED suspect: $n failed search calls, db answering: $(db_healthy "$1" && echo yes || echo no)" > "$f.status"
    log "  $2: result NOT trusted ($n failed search calls / DB not answering) - marked FAILED"
    return 1
  fi
}

step() {  # db step mode case_type extra...   skips a step that already finished ok; one retry after an outage
  local db=$1 st=$2 mode=$3 try
  if done_ok "$db" "$st"; then log "  $st already ok - skipped"; return 0; fi
  for try in 1 2; do
    step_once "$@" && step_clean "$db" "$st" && return 0
    [ "$mode" = load ] && return 1        # a half-done load is redone from scratch by phase1_db
    [ "$try" = 2 ] && return 1
    if db_healthy "$db"; then
      grep -q suspect "$OUT_DIR/$db/$CUR_LABEL/$st.status" 2>/dev/null || return 1   # genuine failure: stays FAILED
      log "  $st: retrying once"
    else
      log "  $db is not answering after $st - waiting for the DB host, bringing $db back up, retrying $st once"
      wait_host || { log "ABORT: DB host unreachable for 60 min"; exit 75; }
      bring_up "$db" || return 1
      warmup "$db"
    fi
  done
}

searches() {  # db prefix "label rates" "int rates" extra...   REPS passes per rate
  local db=$1 pre=$2 lrates=$3 irates=$4; shift 4
  local r n rep
  # WARM_PASS=1: one unrecorded pass (w0_warmup_*, not in the tables) right before s1, so the filter's data is read
  # from disk once before it is measured (e.g. after a restart); only for rates that still have passes to run
  for r in $lrates; do n=$(pct_name "$r")
    [ -n "${WARM_PASS:-}" ] && ! done_ok "$db" "${pre}label_${n}_s${REPS}" && \
      step "$db" "w0_warmup_${pre}label_${n}_$(date +%m%d_%H%M%S)" search LabelFilterPerformanceCase --label-percentage "$r" "$@"
    for rep in $(seq "$REPS"); do
    step "$db" "${pre}label_${n}_s${rep}" search LabelFilterPerformanceCase --label-percentage "$r" "$@"; done; done
  for r in $irates; do n=$(pct_name "$r")
    [ -n "${WARM_PASS:-}" ] && ! done_ok "$db" "${pre}int_${n}_s${REPS}" && \
      step "$db" "w0_warmup_${pre}int_${n}_$(date +%m%d_%H%M%S)" search NewIntFilterPerformanceCase --filter-rate "$r" "$@"
    for rep in $(seq "$REPS"); do
    step "$db" "${pre}int_${n}_s${rep}" search NewIntFilterPerformanceCase --filter-rate "$r" "$@"; done; done
}

# ---------------------------------------------------------------------------------------------------------------------
# Optimisations (phase 2, after the normal runs of ALL DBs). Search-only on the SAME collections, query-time settings only.
# A setting is run only on the rates where it can take effect (match share = label %, or 1 - int filter_rate):
#   endee  pf100k_  prefilter_cardinality_threshold 100000 for label 1/2/5 %   } as in the Endee_v2_filter branch scripts
#          pf50k_   prefilter_cardinality_threshold 50000 for int 0.99          } (filter_benchmark_automation_scripts/*_1m_*)
#          boostN_  filter_boost_percentage N (25 50 75 100) for every rate      (0 = the normal run)
#          pf100kboostN_ / pf50kboostN_  the prefilter cases above at every boost N
#   qdrant acorn_   ACORN (Qdrant >= 1.16) for rates matching < 40 % (Qdrant only uses it below max_selectivity 0.4)
#   milvus iter_    search hint iterative_filter for every rate
#   vespa  tuned_   approximate-threshold 0.05 + filter-first-exploration 0.3 for rates matching < 20 %
#                   (Vespa's filter-first heuristic only acts below filter-first-threshold 0.2)
#   redis  adhoc_   HYBRID_POLICY ADHOC_BF (exact brute force over the matches) for rates matching <= 5 %
ENDEE_BOOSTS="${ENDEE_BOOSTS:-25 50 75 100}"
[ -n "${SMOKE:-}" ] && ENDEE_BOOSTS="${SMOKE_BOOSTS:-50}"

label_below() { local r; for r in $LABEL_RATES; do awk -v r="$r" -v t="$1" 'BEGIN{exit !(r < t)}' && echo -n "$r "; done; }
label_upto()  { local r; for r in $LABEL_RATES; do awk -v r="$r" -v t="$1" 'BEGIN{exit !(r <= t)}' && echo -n "$r "; done; }
int_below()   { local r; for r in $INT_RATES; do awk -v r="$r" -v t="$1" 'BEGIN{exit !((1 - r) < t - 1e-9)}' && echo -n "$r "; done; }
int_upto()    { local r; for r in $INT_RATES; do awk -v r="$r" -v t="$1" 'BEGIN{exit !((1 - r) <= t + 1e-9)}' && echo -n "$r "; done; }
in_list()     { local r; for r in $2; do [[ " $1 " == *" $r "* ]] && echo -n "$r "; done; }

optimisations() {
  local db=$1
  case "$db" in
    endee)
      # prefilter thresholds / rates: defaults = the 1M values; at 10M the same match share needs 10x (env ENDEE_PF_*)
      local pfl="${ENDEE_PF_LABEL:-100000}" pfi="${ENDEE_PF_INT:-50000}"
      local pfl_rates; pfl_rates="$(in_list "$LABEL_RATES" "${ENDEE_PF_LABEL_RATES:-0.01 0.02 0.05}")"
      local pfi_rates; pfi_rates="$(in_list "$INT_RATES" "${ENDEE_PF_INT_RATES:-0.99}")"
      local pl="pf$((pfl / 1000))k" pi="pf$((pfi / 1000))k"
      log "  endee: prefilter_cardinality_threshold $pfl for label [$pfl_rates], $pfi for int [$pfi_rates]"
      searches endee "${pl}_" "$pfl_rates" "" --prefilter-cardinality-threshold "$pfl"
      searches endee "${pi}_" "" "$pfi_rates" --prefilter-cardinality-threshold "$pfi"
      local b; for b in $ENDEE_BOOSTS; do
        log "  endee: filter_boost_percentage $b"
        searches endee "boost${b}_" "$LABEL_RATES" "$INT_RATES" --filter-boost-percentage "$b"
      done
      # prefilter x boost combinations (as the branch's *_various_filter_boosts scripts: prefilter run at every boost)
      [ "${ENDEE_PF_COMBOS:-1}" = 1 ] && for b in $ENDEE_BOOSTS; do
        log "  endee: prefilter $pfl/$pfi with filter_boost_percentage $b"
        searches endee "${pl}boost${b}_" "$pfl_rates" "" --prefilter-cardinality-threshold "$pfl" --filter-boost-percentage "$b"
        searches endee "${pi}boost${b}_" "" "$pfi_rates" --prefilter-cardinality-threshold "$pfi" --filter-boost-percentage "$b"
      done ;;
    qdrant) searches qdrant "acorn_" "$(label_below 0.4)" "$(int_below 0.4)" --acorn ;;
    milvus) searches milvus "iter_" "$LABEL_RATES" "$INT_RATES" --iterative-filter ;;
    vespa)  [ "${VESPA_SKIP_TUNED:-0}" = 1 ] || searches vespa "tuned_" "$(label_below 0.2)" "$(int_below 0.2)" "${VESPA_TUNED[@]}"
            # optional (: filter-first switched OFF (filterFirstThreshold 0) on the same rates - the 20k check had 2/100
            # label queries with 0 hits under Vespa's default filter-first heuristic
            [ "${VESPA_FFOFF:-0}" = 1 ] && searches vespa "ffoff_" "$(label_below 0.2)" "$(int_below 0.2)" --filter-first-threshold 0
            true ;;
    redis)  searches redis "adhoc_" "$(label_upto 0.05)" "$(int_upto 0.05)" --hybrid-policy ADHOC_BF ;;
  esac
}

# ---------------------------------------------------------------------------------------------------------------------
phase1_db() {  # normal run: clean start -> load once (label case) -> every rate with default settings -> stop, DATA KEPT
  local db=$1; CUR_LABEL="filter${SUFFIX}"; mkdir -p "$OUT_DIR/$db/$CUR_LABEL"; db_def "$db"
  local d="$OUT_DIR/$db/$CUR_LABEL"
  if [ -e "$d/phase1.done" ]; then log "=== phase 1 $db already done - skipped"; return 0; fi
  log "=== phase 1 (normal) $db  collection $COLL  dataset '$DSET'  label [$LABEL_RATES]  int [$INT_RATES]  x$REPS"
  local attempt resumed=""
  stop_ndd; dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1; ram_check
  if done_ok "$db" p0_load; then
    resumed=1; echo "phase 1 resumed $(date '+%F %T') after the load" >> "$d/resumed.txt"
    log "  RESUME: $COLL was loaded before - bringing $db back up, then the remaining searches"
    if bring_up "$db" || { ! host_up && wait_host && bring_up "$db"; }; then
      warmup "$db"
    elif [ "$db" != endee ]; then
      log "  RESUME: $db came back without its complete collection - reloading it from scratch"
      mv "$d/p0_load.status" "$d/p0_load.status.lost_$(date +%m%d_%H%M%S)"; resumed=""
    else
      log "  $db could not be brought up - skipped"; return 0
    fi
  fi
  if ! done_ok "$db" p0_load; then
    for attempt in 1 2; do
      if [ "$db" = endee ]; then
        dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1
        log "  $("$HERE_1M/endee_tmux.sh" restart 2>&1)"
        if endee_exists "$COLL"; then
          if [ -s "$d/collection.txt" ] || [ -e "$d/load_started" ]; then   # partial collection of THIS run: kept, new name
            local base="e${SIZE}_int16_labels${SUFFIX}" n=2
            while endee_exists "${base}_r$n"; do n=$((n + 1)); done
            echo "${base}_r$n" > "$d/collection.txt"; db_def endee
            log "  endee: $(cat "$d/load_started" 2>/dev/null) was interrupted - partial collection kept, reloading into $COLL"
          else
            log "  SKIP endee: collection $COLL already exists in ndd (never deleted) - use another SUFFIX"; stop_ndd; return 0
          fi
        fi
        [ -s "$d/collection.txt" ] || echo "$COLL" > "$d/collection.txt"
      else
        stop_ndd; dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1
        dbsh wipe "$db" >> "$OUT_DIR/dbsh.log" 2>&1; log "  $db wiped (container + data)"
        ( start_db "$db" ) || { log "  $db did not start"; wait_host; continue; }; sleep 20
      fi
      footprint "$db" "$COLL" baseline
      echo "$COLL" > "$d/load_started"
      step "$db" p0_load load LabelFilterPerformanceCase --label-percentage 0.01 && break
      db_healthy "$db" && { log "  $db: load FAILED - searches skipped"; return 0; }
      log "  $db: load FAILED and $db is not answering - waiting for the DB host, then loading again (attempt $((attempt + 1)))"
      wait_host || { log "ABORT: DB host unreachable for 60 min"; exit 75; }
    done
    done_ok "$db" p0_load || { log "  $db: load FAILED twice - searches skipped"; return 0; }
    footprint "$db" "$COLL" after_load
  fi
  # DENSE_CASE (e.g. Performance768D1M): also a plain dense search (no filter) on the same label-loaded collection
  if [ -n "${DENSE_CASE:-}" ]; then
    local rep; for rep in $(seq "$REPS"); do step "$db" "dense_s${rep}" search "$DENSE_CASE"; done
  fi
  searches "$db" "" "$LABEL_RATES" "$INT_RATES"
  if [ -n "$resumed" ]; then
    log "  $db: after_search footprint NOT taken - the DB was restarted by the resume (would not be comparable)"
  else
    footprint "$db" "$COLL" after_search
  fi
  echo ok > "$d/phase1.done"
  UP_DB=$db   # still running right now
}

phase2_db() {  # optimisations on the kept collection; the DB that is still up from phase 1 is not restarted
  local db=$1; CUR_LABEL="filter${SUFFIX}"; db_def "$db"
  local d="$OUT_DIR/$db/$CUR_LABEL"
  [ -e "$d/phase1.done" ] && done_ok "$db" p0_load || { log "=== phase 2 $db skipped (no successful load)"; return 0; }
  if [ -e "$d/phase2.done" ]; then log "=== phase 2 $db already done - skipped"; return 0; fi
  log "=== phase 2 (optimisations) $db  collection $COLL"
  if [ "${UP_DB:-}" != "$db" ]; then
    if bring_up "$db" || { ! host_up && wait_host && bring_up "$db"; }; then
      warmup "$db"
    elif [ "${NO_RELOAD:-0}" = 1 ]; then
      log "  $db came back without its complete collection - NO_RELOAD=1: phase 2 $db SKIPPED (no reload)"; return 0
    elif [ "$db" != endee ]; then
      log "  $db came back without its complete collection - reloading it (unrecorded reload), then the optimisations"
      stop_ndd; dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1; dbsh wipe "$db" >> "$OUT_DIR/dbsh.log" 2>&1
      ( start_db "$db" ) || { log "  $db did not start - skipped"; return 0; }; sleep 20
      step_once "$db" "p0_reload_$(date +%m%d_%H%M%S)" load LabelFilterPerformanceCase --label-percentage 0.01 \
        || { log "  $db: reload FAILED - skipped"; return 0; }
      echo "phase 2 reloaded $(date '+%F %T')" >> "$d/resumed.txt"
    else
      log "  $db could not be brought up - skipped"; return 0
    fi
  fi
  optimisations "$db"
  footprint "$db" "$COLL" after_optimisations
  echo ok > "$d/phase2.done"
  UP_DB=$db
}

cleanup_db() {  # end of the run: docker DBs stopped and wiped, Endee collection kept
  local db=$1; db_def "$db"
  if [ "$db" = endee ]; then log "  endee: collection $COLL kept"; stop_ndd
  # flag file KEEP_DOCKER_DB_<db> next to this script (, Milvus 10M fp16/fp32 check): stop only, keep the data
  elif [ -e "$HERE_1M/KEEP_DOCKER_DB_$db" ]; then dbsh stop "$db" >> "$OUT_DIR/dbsh.log" 2>&1; log "  $db stopped, collection $COLL KEPT (flag KEEP_DOCKER_DB_$db)"
  else dbsh stop "$db" >> "$OUT_DIR/dbsh.log" 2>&1; dbsh wipe "$db" >> "$OUT_DIR/dbsh.log" 2>&1; log "  $db stopped and wiped"; fi
}

tune_db() {  # PHASES=tune: ef_search tuning for the dense plots on the KEPT collection (nothing loaded or deleted)
  local db=$1; CUR_LABEL="tune${SUFFIX}"; db_def "$db"
  local d="$OUT_DIR/tune/$db" try rc; mkdir -p "$d"
  if [ -e "$d/tune.done" ]; then log "=== tune $db already done - skipped"; return 0; fi
  log "=== tune $db  collection $COLL  tests [${TUNE_TESTS:-1,2}]  (per-DB log: $OUT_DIR/tune/logs/$db.log)"
  stop_ndd; dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1; ram_check
  ram_clean || { log "  memory not clean - stopping everything again"; stop_ndd; dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1; sleep 30; ram_check; }
  for try in 1 2; do
    if ! { bring_up "$db" || { ! host_up && wait_host && bring_up "$db"; }; }; then
      log "  $db could not be brought up with its complete collection - tuning skipped"; break
    fi
    warmup "$db"
    run_limited "${TUNE_DB_TIMEOUT:-14400}" "$PY" "$HERE_1M/tune_ef.py" --db "$db" --sub "$SUB" --out "$OUT_DIR/tune" --dataset "$DSET" \
        --case "${DENSE_CASE:-Performance768D1M}" --tests "${TUNE_TESTS:-1,2}" --label-prefix "${LABEL_PREFIX:-1m}" -- "${FLAGS[@]}"
    rc=$?
    case $rc in
      0)   echo ok > "$d/tune.done"; break ;;
      124) log "  tune $db: time limit ${TUNE_DB_TIMEOUT:-14400}s reached - stopped, finished targets kept, next DB"; break ;;
      3)   log "  tune $db: several runs failed in a row (DB down?) - $([ $try = 1 ] && echo "restarting $db and resuming once" || echo "giving up")" ;;
      *)   log "  tune $db: tune_ef.py exited $rc - $([ $try = 1 ] && echo "restarting $db and resuming once" || echo "giving up")" ;;
    esac
    [ $try = 1 ] && { host_up || wait_host || { log "ABORT: DB host unreachable for 60 min"; exit 75; }; stop_ndd; dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1; }
  done
  log "  tune $db finished: $(grep -c "FINAL" "$OUT_DIR/tune/logs/$db.log" 2>/dev/null) of 5 targets have a final run"
}

ram_clean() { tail -1 "$OUT_DIR/ram_checks.txt" 2>/dev/null | awk '{exit !($6 == 0 && $7 == "stopped" && $4 < 4000)}'; }

run_limited() {  # seconds cmd...: own process group, killed (TERM, then KILL) after the limit -> rc 124
  local lim=$1; shift
  setsid "$@" >> "$MASTER_LOG" 2>&1 &
  local pid=$! t0; t0=$(date +%s)
  while kill -0 "$pid" 2>/dev/null; do
    sleep 10
    if (( $(date +%s) - t0 >= lim )); then
      kill -TERM -- -"$pid" 2>/dev/null; sleep 60; kill -KILL -- -"$pid" 2>/dev/null
      # VectorDBBench runs started by tune_ef.py have their own process groups: kill those that are left
      pkill -TERM -f "$REPO_DIR/venv/bin/vectordbbench .*--task-label ${LABEL_PREFIX:-1m}_[a-z]*_tune_" 2>/dev/null; sleep 20
      pkill -KILL -f "$REPO_DIR/venv/bin/vectordbbench .*--task-label ${LABEL_PREFIX:-1m}_[a-z]*_tune_" 2>/dev/null
      wait "$pid" 2>/dev/null; return 124
    fi
  done
  wait "$pid"
}

log "##### filter run  run_id=$RUN_ID  out=$OUT_DIR  DBS=[$DBS]  PHASES=${PHASES:-1 2}  k=$K conc=$NUM_CONCURRENCY dur=${CONC_DURATION}s m/efc/ef=$M/$EF_CON/$EF_SEARCH"
record_environment
last=""; for db in $DBS; do last=$db; done; UP_DB=""
if [[ " ${PHASES:-1 2} " == *" 1 "* ]]; then
  log "##### PHASE 1 - normal runs (default settings) for every DB"
  for db in $DBS; do phase1_db "$db"; done
  "$PY" "$HERE_1M/collect_filters.py" "$OUT_DIR" >> "$MASTER_LOG" 2>&1
  if [[ " ${PHASES:-1 2} " != *" 2 "* ]]; then   # no phase 2: stop everything (collections KEPT) and check memory
    log "##### all DBs done - stopping everything (collections kept)"; stop_ndd; dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1; ram_check
  fi
fi
if [[ " ${PHASES:-1 2} " == *" tune "* ]]; then
  log "##### TUNE - ef_search tuning for the dense plots, one DB at a time (collections kept)"
  for db in $DBS; do tune_db "$db"; done
  stop_ndd; dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1; ram_check
fi
if [[ " ${PHASES:-1 2} " == *" 2 "* ]]; then
  log "##### PHASE 2 - optimisations ($last first: still running from phase 1, unless resumed)"
  phase2_db "$last"
  for db in $DBS; do [ "$db" = "$last" ] || phase2_db "$db"; done
  for db in $DBS; do cleanup_db "$db"; done
fi
"$PY" "$HERE_1M/collect_filters.py" "$OUT_DIR" >> "$MASTER_LOG" 2>&1 || log "  collect FAILED"
log "##### filter run done: $OUT_DIR/passes.csv"
