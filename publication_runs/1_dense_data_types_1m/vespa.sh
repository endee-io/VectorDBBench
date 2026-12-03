#!/usr/bin/env bash
# Vespa 1M benchmark: float, bfloat16, int8 (scale from the dataset maximum), binary - one schema (collection) per config.
#   ./vespa.sh                         # all four
#   LABELS=int8,binary ./vespa.sh      # a subset
# Only Vespa runs during the benchmark (db.sh stop all; db.sh start vespa); Vespa is stopped again at the end (data kept).
# Do NOT run "db.sh test vespa" before: it deploys a sample application that the benchmark deploy would have to replace.
set -uo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../engine/settings.sh"
mkdir -p "$OUT_DIR"; source "$HERE_1M/lib.sh"

log "##### Vespa 1M  run_id=$RUN_ID  out=$OUT_DIR"
log "only Vespa will run: db.sh stop all && db.sh start vespa"
dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1
start_db vespa
tail -3 "$OUT_DIR/dbsh.log" | sed 's/^/  db.sh: /' | tee -a "$MASTER_LOG"
record_environment

prev=""
for cfg in "float none" "bfloat16 bfloat16" "int8 int8" "binary binary"; do
  set -- $cfg; label=$1; quant=$2; coll="v1m_${label}"
  if [ -n "${LABELS:-}" ] && ! [[ ",$LABELS," == *",$label,"* ]]; then continue; fi
  extra=(); [ "$quant" = int8 ] && extra=(--int8-max-abs "$INT8_MAX_ABS")
  run_config vespa "$label" "$coll" "$prev" \
    vespa --uri "http://$DB_HOST" --port 8080 --config-port 19071 --collection-name "$coll" \
          --m "$M" --ef-construction "$EF_CON" --ef-search "$EF_SEARCH" --quantization "$quant" "${extra[@]}"
  prev=$coll
done

log "stopping Vespa (each collection was deleted after its config unless DELETE_AFTER=0)"
dbsh stop vespa >> "$OUT_DIR/dbsh.log" 2>&1
"$PY" "$HERE_1M/collect_dense.py" "$OUT_DIR" | tee -a "$MASTER_LOG" >/dev/null
"$PY" "$HERE_1M/make_results.py" "$OUT_DIR" >> "$MASTER_LOG" 2>&1   # RESULTS.md with every number
log "##### Vespa done. Summary: $OUT_DIR/summary.md"
