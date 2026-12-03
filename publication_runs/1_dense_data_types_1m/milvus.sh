#!/usr/bin/env bash
# Milvus 1M FINAL rerun () - every config on a COMPLETELY FRESH Milvus, with the fixed client:
#   * force merge into one segment (commit 3cc3ff9), segment count recorded in the footprint
#   * HNSW_SQ SQ4U with --cosine-via-ip (SQ4U under COSINE quantized the raw, un-normalised vectors -> recall 0.09)
#   * HNSW_PQ with --pq-m 384 (= D/2, Milvus' recommended value; the CLI was stuck at m=32 -> recall 0.27)
#   * new: hnsw_vecfield_int8 (INT8_VECTOR field, scale from the dataset maximum 5.5046)
# Per config: db.sh wipe milvus + start -> footprint baseline -> p1 load (+search) -> footprint after_load -> p2, p3 search
#   -> footprint after_search.  refine_k is a SEARCH parameter, so the *_k4 configs reuse the k1 collection: right after
#   the k1 config, three search passes (s1-s3) with --refine-k 4 run on the same collection, then its footprint.
#   ./milvus.sh                 all configs     RUN_ID=<id> ./milvus.sh  resume (finished configs skipped)
#   DRY_RUN=1 ./milvus.sh       only check every command parses
set -uo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../engine/settings.sh"
[ -n "${DRY_RUN:-}" ] && OUT_DIR=$(mktemp -d)
export DELETE_AFTER=0   # the next config wipes Milvus anyway; the k1 collection must survive for its k4 passes
mkdir -p "$OUT_DIR"; source "$HERE_1M/lib.sh"

IVF_LISTS="${IVF_LISTS:-1024}"; IVF_PROBES="${IVF_PROBES:-64}"
HNSW="--m $M --ef-construction $EF_CON --ef-search $EF_SEARCH"
IVF="--lists $IVF_LISTS --probes $IVF_PROBES"
SQ4U="--sq-type sq4u --refine true --refine-type fp32 --cosine-via-ip"
PQ="--pq-m 384 --nbits 8 --refine true --refine-type fp32"
CONFIGS=(   # label | sub-command | extra flags (k1 configs; "|k4" = also run the refine_k 4 searches on the same collection)
  "hnsw_fp32|milvushnsw|$HNSW|"
  "hnsw_vecfield_fp16|milvushnsw|$HNSW --vector-dtype float16|"
  "hnsw_vecfield_bf16|milvushnsw|$HNSW --vector-dtype bfloat16|"
  "hnsw_vecfield_int8|milvushnsw|$HNSW --vector-dtype int8 --int8-max-abs $INT8_MAX_ABS|"
  "hnsw_sq8_refine_fp32|milvushnswsq|$HNSW --sq-type sq8 --refine true --refine-type fp32 --refine-k 1|"
  "hnsw_sq8_norefine|milvushnswsq|$HNSW --sq-type sq8 --refine false --refine-type fp32 --refine-k 1|"
  "hnsw_sq6_refine_fp32|milvushnswsq|$HNSW --sq-type sq6 --refine true --refine-type fp32 --refine-k 1|"
  "hnsw_fp16_refine_fp32|milvushnswsq|$HNSW --sq-type fp16 --refine true --refine-type fp32 --refine-k 1|"
  "hnsw_bf16_refine_fp32|milvushnswsq|$HNSW --sq-type bf16 --refine true --refine-type fp32 --refine-k 1|"
  "hnsw_sq4u_refine_fp32|milvushnswsq|$HNSW $SQ4U --refine-k 1|k4"
  "hnsw_pq384_refine_fp32|milvushnswpq|$HNSW $PQ --refine-k 1|k4"
  "ivf_flat|milvusivfflat|$IVF|"
  "ivf_sq8|milvusivfsq8|$IVF|"
  "ivf_rabitq_refine_q8|milvusivfrabitq|$IVF --refine true --refine-type fp32 --rbq-bits-query 8 --refine-k 1|"
)

pre_config_hook() {  # wipe -> fresh start before every config (data + etcd + MinIO removed)
  dbsh stop milvus >> "$OUT_DIR/dbsh.log" 2>&1
  dbsh wipe milvus >> "$OUT_DIR/dbsh.log" 2>&1
  log "  milvus wiped (containers + data)"
  start_db milvus
  sleep 20
}

run_k4() {  # label coll sub extra  -> s1-s3 search passes with --refine-k 4 on the collection of the k1 config
  local label=$1 coll=$2 sub=$3 extra=$4 k4="${1}_k4" s ok=1
  for s in s1_search s2_search s3_search; do [ "$(cat "$OUT_DIR/milvus/$k4/$s.status" 2>/dev/null)" = ok ] || ok=""; done
  if [ -n "$ok" ]; then log "=== milvus / $k4 already complete in this run - skipped"; return 0; fi
  if [ "$(cat "$OUT_DIR/milvus/$label/p1_load.status" 2>/dev/null)" != ok ]; then
    log "=== milvus / $k4 skipped: the k1 load ($label) did not succeed"; return 0
  fi
  CUR_LABEL=$k4; mkdir -p "$OUT_DIR/milvus/$k4"
  log "=== milvus / $k4  (same collection $coll, search parameter refine_k 4)"
  extra=${extra/--refine-k 1/--refine-k 4}
  for s in s1_search s2_search s3_search; do
    # shellcheck disable=SC2086
    run_step milvus "$k4" "$coll" "$s" search "$sub" --uri "http://$DB_HOST:19530" --collection-name "$coll" $extra
  done
  footprint milvus "$coll" after_search
}

if [ -z "${DRY_RUN:-}" ]; then
  log "##### Milvus 1M FINAL  run_id=$RUN_ID  out=$OUT_DIR  (IVF lists=$IVF_LISTS probes=$IVF_PROBES)"
  log "only Milvus will run: db.sh stop all; Milvus wiped before every config"
  dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1
  record_environment
fi

for cfg in "${CONFIGS[@]}"; do
  IFS='|' read -r label sub extra k4 <<<"$cfg"; coll="m1m_${label}"
  if [ -n "${LABELS:-}" ] && ! [[ ",$LABELS," == *",$label,"* ]]; then continue; fi
  # shellcheck disable=SC2086
  run_config milvus "$label" "$coll" "" "$sub" --uri "http://$DB_HOST:19530" --collection-name "$coll" $extra
  if [ "$k4" = k4 ] && [ -z "${DRY_RUN:-}" ]; then run_k4 "$label" "$coll" "$sub" "$extra"; fi
done

[ -n "${DRY_RUN:-}" ] && exit 0
log "wiping Milvus (nothing left behind)"
dbsh stop milvus >> "$OUT_DIR/dbsh.log" 2>&1; dbsh wipe milvus >> "$OUT_DIR/dbsh.log" 2>&1
"$PY" "$HERE_1M/collect_dense.py" "$OUT_DIR" | tee -a "$MASTER_LOG" >/dev/null
"$PY" "$HERE_1M/make_results.py" "$OUT_DIR" >> "$MASTER_LOG" 2>&1
log "##### Milvus FINAL done. Summary: $OUT_DIR/summary.md   every pass: $OUT_DIR/passes.csv"
