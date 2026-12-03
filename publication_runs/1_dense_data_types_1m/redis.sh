#!/usr/bin/env bash
# Redis 1M benchmark: FLOAT32, FLOAT16, BFLOAT16 (Redis query engine, HNSW), one collection (index) per config.
#   ./redis.sh                         # all three
#   LABELS=float16 ./redis.sh          # a subset
# Only Redis runs during the benchmark (db.sh stop all; db.sh start redis); Redis is stopped again at the end (data kept).
set -uo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../engine/settings.sh"
mkdir -p "$OUT_DIR"; source "$HERE_1M/lib.sh"

log "##### Redis 1M  run_id=$RUN_ID  out=$OUT_DIR"
log "only Redis will run: db.sh stop all && db.sh start redis"
dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1
start_db redis
tail -2 "$OUT_DIR/dbsh.log" | sed 's/^/  db.sh: /' | tee -a "$MASTER_LOG"
record_environment

prev=""
for cfg in "float32 FLOAT32" "float16 FLOAT16" "bfloat16 BFLOAT16"; do
  set -- $cfg; label=$1; vtype=$2; coll="r1m_${label}"
  if [ -n "${LABELS:-}" ] && ! [[ ",$LABELS," == *",$label,"* ]]; then continue; fi
  run_config redis "$label" "$coll" "$prev" \
    redis --host "$DB_HOST" --port 6379 --no-ssl --cmd --collection-name "$coll" \
          --m "$M" --ef-construction "$EF_CON" --ef-runtime "$EF_SEARCH" --vector-type "$vtype"
  prev=$coll
done

log "stopping Redis (each collection was deleted after its config unless DELETE_AFTER=0)"
dbsh stop redis >> "$OUT_DIR/dbsh.log" 2>&1
"$PY" "$HERE_1M/collect_dense.py" "$OUT_DIR" | tee -a "$MASTER_LOG" >/dev/null
"$PY" "$HERE_1M/make_results.py" "$OUT_DIR" >> "$MASTER_LOG" 2>&1   # RESULTS.md with every number
log "##### Redis done. Summary: $OUT_DIR/summary.md"
