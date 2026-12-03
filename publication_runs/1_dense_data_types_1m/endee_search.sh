#!/usr/bin/env bash
# Endee 1M SEARCH-ONLY re-run on the kept collections (e1M_<precision>), no loading, nothing deleted.
#   ./endee_search.sh                      # all 6 precisions
#   LABELS=int16,float32 ./endee_search.sh
# Per precision: restart ndd in tmux (only this collection gets loaded) -> baseline memory -> w0 warm-up pass (recorded,
# not averaged: the first queries after a restart load the collection from disk) -> s1, s2, s3 search-only passes ->
# memory/disk after the searches. CPU usage of the DB host and of this client is sampled every second during every pass
# (cpu_*.vmstat) to show which side limits QPS.
set -uo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../engine/settings.sh"
mkdir -p "$OUT_DIR"; source "$HERE_1M/lib.sh"
export ENDEE_DATA_DIR="${ENDEE_DATA_DIR:-${NDD_DIR}/data}"
ENDEE_URL="${ENDEE_URL:-http://$DB_HOST:8080/api/v2}"
ENDEE_TOKEN="${ENDEE_TOKEN:-${ENDEE_TOKEN}}"

timed_step() {  # same as run_step, plus 1-s CPU sampling on both machines for the duration of the pass
  local db=$1 label=$2 coll=$3 step=$4; shift 4
  local d="$OUT_DIR/$db/$label"; mkdir -p "$d"
  ssh -n "$SSH_TARGET" "vmstat -n 1" > "$d/cpu_${step}_server.vmstat" 2>/dev/null & local s_pid=$!
  vmstat -n 1 > "$d/cpu_${step}_client.vmstat" 2>/dev/null & local c_pid=$!
  run_step "$db" "$label" "$coll" "$step" search "$@"; local rc=$?
  kill $s_pid $c_pid 2>/dev/null; wait $s_pid $c_pid 2>/dev/null
  return $rc
}

log "##### Endee 1M search-only re-run  run_id=$RUN_ID  out=$OUT_DIR"
dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1
record_environment
for p in int16 int8 int8e float16 float32 binary; do
  label=$p; coll="e1M_${p}"; CUR_LABEL=$label
  if [ -n "${LABELS:-}" ] && ! [[ ",$LABELS," == *",$label,"* ]]; then continue; fi
  mkdir -p "$OUT_DIR/endee/$label"; log "=== endee / $label  (collection $coll, search only)"
  out=$("$HERE_1M/endee_tmux.sh" restart 2>&1) || { log "  $out - skipping $label"; continue; }; log "  $out"
  footprint endee "$coll" baseline
  A=(endee --token "$ENDEE_TOKEN" --region location --base-url "$ENDEE_URL" --collection-name "$coll"
     --m "$M" --ef-con "$EF_CON" --ef-search "$EF_SEARCH" --space-type cosine --precision "$p")
  timed_step endee "$label" "$coll" w0_warmup "${A[@]}" || continue
  for s in s1_search s2_search s3_search; do timed_step endee "$label" "$coll" "$s" "${A[@]}"; done
  footprint endee "$coll" after_load      # memory with the collection loaded and searched (same fields as the load run)
done
log "done - collections kept, ndd left running in tmux"
"$PY" "$HERE_1M/cpu_summary.py" "$OUT_DIR" >> "$MASTER_LOG" 2>&1
"$PY" "$HERE_1M/collect_dense.py" "$OUT_DIR" | tee -a "$MASTER_LOG" >/dev/null
"$PY" "$HERE_1M/make_results.py" "$OUT_DIR" >> "$MASTER_LOG" 2>&1
log "##### ALL DONE. Summary: $OUT_DIR/summary.md  CPU: $OUT_DIR/cpu_usage.csv"
