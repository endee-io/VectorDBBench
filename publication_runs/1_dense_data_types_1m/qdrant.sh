#!/usr/bin/env bash
# Qdrant 1M benchmark: every precision/quantization from the 50K matrix, one collection per config.
#   ./qdrant.sh                                  # all 18 configs (~6-7 h; product_x4 alone may take ~2 h, it runs last)
#   LABELS=fp32,scalar_int8 ./qdrant.sh          # a subset
#   DRY_RUN=1 ./qdrant.sh                        # only check every command parses (touches no database)
# Only Qdrant runs (db.sh stop all; db.sh start qdrant); it is restarted before every config for a clean RAM baseline
# and stopped at the end (data kept). Fixes from the 50K work are in the client: indexing is deferred to optimize(),
# which waits until every vector is indexed; quantized search rescores with the original vectors.
# Transport: every config is loaded once over REST (the VectorDBBench default) and searched 3x over REST (p1 load+search, p2, p3)
# and 2x over gRPC (p4, p5, --prefer-grpc true, port 6334) on the SAME collection, so both protocols are measured for every config. NOTE: on afternoon every REST request from this client stalled ~44 ms on a reused HTTP/1.1
# connection (2-3 ms with curl or gRPC); it was fine that morning. Check REST latency before a long run.
set -uo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../engine/settings.sh"
[ -n "${DRY_RUN:-}" ] && OUT_DIR=$(mktemp -d)   # dry run: write nothing into runs/
mkdir -p "$OUT_DIR"; source "$HERE_1M/lib.sh"

CONFIGS=(   # label | extra qdrantlocal flags
  "fp32|"
  "datatype_float16|--datatype float16"
  "datatype_turbo16|--datatype turbo16"
  "datatype_turbo8|--datatype turbo8"
  "datatype_turbo4|--datatype turbo4"
  "scalar_int8|--quantization scalar"
  "turbo_8bit|--quantization turbo_8bit"
  "turbo_4bit|--quantization turbo_4bit"
  "turbo_2bit|--quantization turbo_2bit"
  "turbo_1_5bit|--quantization turbo_1_5bit"
  "turbo_1bit|--quantization turbo_1bit"
  "turbo_1bit_oversample3|--quantization turbo_1bit --quant-oversampling 3"
  "binary_2bit|--quantization binary_2bit"
  "binary_1_5bit|--quantization binary_1_5bit"
  "binary_1bit|--quantization binary"
  "binary_1bit_oversample3|--quantization binary --quant-oversampling 3"
  "product_x16|--quantization product_x16"
  "product_x4|--quantization product_x4"
)

if [ -z "${DRY_RUN:-}" ]; then
  log "##### Qdrant 1M  run_id=$RUN_ID  out=$OUT_DIR"
  log "only Qdrant will run: db.sh stop all && db.sh start qdrant"
  dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1; start_db qdrant
  tail -2 "$OUT_DIR/dbsh.log" | sed 's/^/  db.sh: /' | tee -a "$MASTER_LOG"
  record_environment
fi

prev=""
for cfg in "${CONFIGS[@]}"; do
  label=${cfg%%|*}; extra=${cfg#*|}; coll="q1m_${label}"
  if [ -n "${LABELS:-}" ] && ! [[ ",$LABELS," == *",$label,"* ]]; then continue; fi
  # shellcheck disable=SC2086
  run_config qdrant "$label" "$coll" "$prev" \
    qdrantlocal --url "http://$DB_HOST:6333" --collection-name "$coll" \
                --m "$M" --ef-construct "$EF_CON" --hnsw-ef "$EF_SEARCH" $extra
  prev=$coll
done

[ -n "${DRY_RUN:-}" ] && exit 0
log "stopping Qdrant (each collection was deleted after its config unless DELETE_AFTER=0)"
dbsh stop qdrant >> "$OUT_DIR/dbsh.log" 2>&1
"$PY" "$HERE_1M/collect_dense.py" "$OUT_DIR" | tee -a "$MASTER_LOG" >/dev/null
"$PY" "$HERE_1M/make_results.py" "$OUT_DIR" >> "$MASTER_LOG" 2>&1   # RESULTS.md with every number
log "##### Qdrant done. Summary: $OUT_DIR/summary.md"
