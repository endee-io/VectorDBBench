#!/usr/bin/env bash
# tier of machine_size.sh - the machine type of the original 1M runs.
# Correct Milvus disk numbers for the 1M results: the 14 recorded dense configs (dense_1m), the 1M filter
# collection (filter_1m) and the 3 Quora hybrid collections (from the Quora hybrid run).
# Each: the EXACT recorded load command (collection renamed *_dsz, no searches), then footprint.py (fixed method: live segments'
# data + index files, apparent + allocated), then the collection is dropped. Two loads at a time (lanes) to fit the time budget;
# Milvus garbage collection 60 s during this step (disk only), restored after. Milvus is wiped before and after.
set -u
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../config.sh"
OUT=${1:-${RESULTS_DIR}/machine_size/milvus_disk_1m}; mkdir -p $OUT; LOG=$OUT/run.log
B1M=${ENGINE_DIR}; PY=${PY}; XPY=${XPY}
FP=${ENGINE_DIR}/footprint.py
SSH=(ssh -n -o BatchMode=yes -o ConnectTimeout=20 ${SSH_TARGET}); H=${DB_HOST}; MC='~/db-builds/milvus'
DEADLINE=$(( $(date +%s) + ${MAX_MIN:-300} * 60 ))     # whole step at most 5 h by default
log() { echo "[$(date '+%F %T')] $*" | tee -a "$LOG"; }
dbsh() { "${SSH[@]}" "cd ~/db-builds && ./db.sh $*" >> "$LOG" 2>&1; }
healthy() { [ "$(curl -s -m 5 http://$H:9091/healthz)" = OK ]; }
freegb() { "${SSH[@]}" "df -BG --output=avail / | tail -1 | tr -dc 0-9"; }
milvus_gc() {
  if [ "$1" = on ]; then
    "${SSH[@]}" "cd $MC && printf 'dataCoord:\n  gc:\n    interval: 60\n    dropTolerance: 60\n    missingTolerance: 600\n' > user.yaml; [ -f docker-compose.yml.bak_gc ] || cp docker-compose.yml docker-compose.yml.bak_gc; grep -q 'configs/user.yaml' docker-compose.yml || sed -i 's#^      - \${DOCKER_VOLUME_DIRECTORY:-.}/volumes/milvus:/var/lib/milvus\$#&\n      - ./user.yaml:/milvus/configs/user.yaml#' docker-compose.yml; echo milvus GC 60 s on" >> "$LOG" 2>&1
  else
    "${SSH[@]}" "cd $MC; [ -f docker-compose.yml.bak_gc ] && mv docker-compose.yml.bak_gc docker-compose.yml; rm -f user.yaml; echo milvus default settings, user.yaml mounts: \$(grep -c user.yaml docker-compose.yml)" >> "$LOG" 2>&1
  fi; }
trap 'log "killed - stopping Milvus, restoring settings, wiping test data"; dbsh stop milvus; milvus_gc off; dbsh wipe milvus; exit 130' TERM INT HUP

# ---- the jobs: name | collection | kind (vdbb / hybrid) | command arguments | expected minutes (from the original load times)
J=$OUT/jobs.tsv
$PY - "${RUNS_DIR}/${DENSE_1M_MILVUS_RUN}/commands_milvus.txt" "${RUNS_DIR}/${FILTER_1M_RUN}/commands_milvus.txt" > $J <<'E'
import re, shlex, sys
mins = {"hnsw_fp32": 16, "hnsw_vecfield_fp16": 10, "hnsw_vecfield_bf16": 9, "hnsw_vecfield_int8": 6, "hnsw_sq8_refine_fp32": 19,
        "hnsw_sq8_norefine": 12, "hnsw_sq6_refine_fp32": 18, "hnsw_fp16_refine_fp32": 17, "hnsw_bf16_refine_fp32": 16,
        "hnsw_sq4u_refine_fp32": 30, "hnsw_pq384_refine_fp32": 60, "ivf_flat": 13, "ivf_sq8": 9, "ivf_rabitq_refine_q8": 14, "filter": 10}
for f, step in ((sys.argv[1], "p1_load"), (sys.argv[2], "p0_load")):
    for block in open(f).read().split("# ---- ")[1:]:
        head, body = block.split("\n", 1)
        if f"/ {step} " not in head:
            continue
        cfg = head.split(" / ")[1]
        args = shlex.split(body.replace("\\\n", " ").strip().split("\n\n")[0])
        args = [a for a in args if not re.match(r"^[A-Z_]+=", a)][1:]
        i = args.index("--collection-name"); coll = args[i + 1] + "_dsz"; args[i + 1] = coll
        args = [{"--search-serial": "--skip-search-serial", "--search-concurrent": "--skip-search-concurrent"}.get(a, a) for a in args]
        i = args.index("--task-label"); args[i + 1] = "dsz_" + args[i + 1]
        print("\t".join([("filter_1m" if cfg == "filter" else cfg), coll, "vdbb", shlex.join(args), str(mins.get(cfg, 15))]))
E
$PY -c "import sys; sys.path.insert(0, '${ENGINE_DIR}'); import cfg; open(sys.argv[1], 'w').write(cfg.localize(open(sys.argv[1]).read()))" "$J"
for q in "run/milvus_hnsw_vecfield_fp16_bm25" "run/milvus_hnsw_vecfield_fp16_pmbm25" "run/milvus_hnsw_vecfield_fp16_splade"; do
  cmd=$(sed 's/--index-name \(hq_[a-z0-9_]*\)/--index-name \1_dsz/; s/--results \(hq_[a-z0-9_]*\)/--results \1_dsz/' ${QUORA_RUNS}/$q/load.command.txt)
  coll=$(echo "$cmd" | grep -oE -- '--index-name [a-z0-9_]+' | awk '{print $2}')
  printf "quora_%s\t%s\thybrid\t%s\t5\n" "${q##*milvus_}" "$coll" "$cmd" >> $J
done
log "##### Milvus 1M + Quora disk re-measurement: $(wc -l < $J) collections, deadline $(date -d @$DEADLINE '+%H:%M')"

run_job() {   # name coll kind args mins
  local name=$1 coll=$2 kind=$3 args=$4 mins=$5 t0; t0=$(date +%s)
  if python3 -c "import json,sys; assert json.load(open(sys.argv[1]))['native']['native_disk_bytes'] > 0" $OUT/footprint_$name.json 2>/dev/null; then
    log "  $name: measured before (resume) - skipped"; return; fi
  if [ $(( t0 + mins * 60 * 13 / 10 )) -gt $DEADLINE ]; then log "  SKIPPED $name: would not finish before the deadline (~$mins min)"; return; fi
  [ "$(freegb)" -lt 40 ] && { log "  SKIPPED $name: less than 40 GB free"; return; }
  log "  -- $name ($coll) started"
  if [ "${WIPE_EACH:-0}" = 1 ]; then   # fresh Milvus for EVERY collection, as in the original 1M runs (one long-running
    dbsh stop milvus; dbsh wipe milvus; dbsh start milvus   # Milvus hung the 16 GB server after 5 sequential loads)
    for _ in $(seq 60); do healthy && break; sleep 10; done
    healthy || { log "  SKIPPED $name: Milvus not healthy after restart"; return; }
  fi
  if [ "$kind" = vdbb ]; then
    ( export NUM_PER_BATCH=1000 DATASET_LOCAL_DIR=${DATASET_DIR}; eval "timeout $(( mins * 60 * 3 )) ${VDBB} $args" ) > $OUT/$name.log 2>&1
  else
    ( eval "timeout $(( mins * 60 * 6 )) bash -c $(printf %q "$args")" ) > $OUT/$name.log 2>&1
  fi
  timeout 900 $PY $FP --db milvus --collection "$coll" --phase loaded --out $OUT/footprint_$name.json >> $OUT/footprint.log 2>&1
  log "     $name: load $(( $(date +%s) - t0 ))s | $(python3 -c "import json,sys;n=json.load(open(sys.argv[1]))['native'];M=2**20;print('LIVE %.1f MiB (data %.1f + index %.1f), allocated %.1f MiB, %s segments | old method %.1f MiB'%(n['native_disk_bytes']/M,n['native_disk_binlog_bytes']/M,n['native_disk_index_bytes']/M,(n.get('native_disk_alloc_bytes') or 0)/M,n['persistent_segments'],(n.get('native_disk_raw_dir_bytes') or 0)/M))" $OUT/footprint_$name.json 2>&1 | cut -c1-200)"
  timeout 900 $PY -c "from pymilvus import MilvusClient; MilvusClient(uri='http://$H:19530', timeout=600).drop_collection('$coll')" >> "$LOG" 2>&1
}

dbsh stop all; dbsh wipe milvus; milvus_gc on; dbsh start milvus; for _ in $(seq 60); do healthy && break; sleep 10; done
# two lanes, longest jobs first, balanced by expected minutes
lane() { while IFS=$'\t' read -r n c k a m; do run_job "$n" "$c" "$k" "$a" "$m"; done < "$1"; }
if [ "${LANES:-2}" = 1 ]; then   # ONE load at a time (two parallel loads hung the 16 GB server on )
  sort -t$'\t' -k5,5nr $J > $OUT/laneA.tsv; : > $OUT/laneB.tsv; log "  one load at a time (LANES=1)"
  lane $OUT/laneA.tsv
else
  sort -t$'\t' -k5,5nr $J | awk -F'\t' 'BEGIN{a=0;b=0} {if (a<=b) {print > "'$OUT'/laneA.tsv"; a+=$5} else {print > "'$OUT'/laneB.tsv"; b+=$5}}'
  lane $OUT/laneA.tsv & PA=$!
  sleep 90; lane $OUT/laneB.tsv & PB=$!
  wait $PA $PB
fi
dbsh stop milvus; milvus_gc off; dbsh wipe milvus
log "##### done: $(ls $OUT/footprint_*.json 2>/dev/null | wc -l) of $(wc -l < $J) measured"
