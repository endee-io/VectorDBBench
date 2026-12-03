#!/usr/bin/env bash
# Endee (ndd) 1M benchmark: every precision, one collection per config, collections are KEPT (not deleted).
#   ./endee.sh                                  # all 6: int16 int8 int8e float16 float32 binary
#   LABELS=int16,float32 ./endee.sh             # a subset
#   DRY_RUN=1 ./endee.sh                        # only check every command parses (touches no database)
# ndd runs in the tmux session "ndd" on the DB host. Before every config it is restarted there (Ctrl-C + same command,
# endee_tmux.sh) so its memory starts from an empty baseline: RAM = growth of the ndd process from that baseline to after the
# load (heap + memory-mapped data files), i.e. exactly this collection. Disk = the collection's folder under NDD_DATA_DIR.
# Auth: ndd requires a token; data calls use root impersonation of the "bench" db: root/bench:<root token>.
set -uo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../engine/settings.sh"
[ -n "${DRY_RUN:-}" ] && OUT_DIR=$(mktemp -d)   # dry run: write nothing into runs/
mkdir -p "$OUT_DIR"; source "$HERE_1M/lib.sh"

export DELETE_AFTER=0                                   # keep every collection
export ENDEE_DATA_DIR="${ENDEE_DATA_DIR:-${NDD_DIR}/data}"
ENDEE_URL="${ENDEE_URL:-http://$DB_HOST:8080/api/v2}"
ENDEE_TOKEN="${ENDEE_TOKEN:-${ENDEE_TOKEN}}"

pre_config_hook() {   # called by run_config right before the baseline measurement
  local out; out=$("$HERE_1M/endee_tmux.sh" restart 2>&1); local rc=$?
  log "  $out"; return $rc
}

if [ -z "${DRY_RUN:-}" ]; then
  log "##### Endee 1M  run_id=$RUN_ID  out=$OUT_DIR"
  log "other databases stopped (db.sh stop all); ndd is managed in tmux session '${ENDEE_TMUX_SESSION:-ndd}'"
  dbsh stop all >> "$OUT_DIR/dbsh.log" 2>&1
  curl -sf -m 5 "http://$DB_HOST:8080/api/v2/health" >/dev/null || { log "ABORT: ndd is not answering on $DB_HOST:8080"; exit 2; }
  record_environment
  ssh -n "$SSH_TARGET" "cd ~/ndd && git log -1 --format='ndd commit: %h %cd' --date=short; ls -la build/ndd" >> "$OUT_DIR/environment.txt" 2>&1
fi

for p in int16 int8 int8e float16 float32 binary; do
  label=$p; coll="e1M_${p}"
  if [ -n "${LABELS:-}" ] && ! [[ ",$LABELS," == *",$label,"* ]]; then continue; fi
  run_config endee "$label" "$coll" "" \
    endee --token "$ENDEE_TOKEN" --region location --base-url "$ENDEE_URL" --collection-name "$coll" \
          --m "$M" --ef-con "$EF_CON" --ef-search "$EF_SEARCH" --space-type cosine --precision "$p"
done

[ -n "${DRY_RUN:-}" ] && exit 0
log "done - all collections kept in ndd (e1M_*); ndd left running in tmux"
"$PY" "$HERE_1M/collect_dense.py" "$OUT_DIR" | tee -a "$MASTER_LOG" >/dev/null
"$PY" "$HERE_1M/make_results.py" "$OUT_DIR" >> "$MASTER_LOG" 2>&1   # RESULTS.md with every number
log "##### Endee done. Summary: $OUT_DIR/summary.md"
