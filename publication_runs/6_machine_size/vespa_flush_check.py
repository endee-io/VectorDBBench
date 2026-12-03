#!/usr/bin/env python3
"""Vespa disk before / after a forced flush .
Vespa keeps attributes (vector tensor, HNSW graph, id, label) in RAM and writes them to disk snapshots only from time to time;
until then the data is safe in its transaction log. Its own disk metric (content_proton_documentdb_disk_usage) counted only the
document store. This measures, with footprint.py (metric + document-database folder + transaction log, apparent and
allocated): right after the collection is ready, then after `vespa-proton-cmd --local triggerFlush` once the folders stop
changing. 1m = fresh load with the RAM-test command (bfloat16, same as the recorded 1M Vespa config); 10m = restored from the
S3 backup. The collection is deleted at the end.  usage: vespa_flush_check.py 1m|10m <label>"""
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.normpath(_os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "../engine")))
import cfg  # noqa: E402  (settings from config.sh)
import json, os, subprocess, sys, time
from pathlib import Path

SCALE, LABEL = sys.argv[1], sys.argv[2]
RAMDIR = Path(f"{cfg.ENGINE_DIR}/ram_disk")
sys.path.insert(0, str(RAMDIR)); os.chdir(RAMDIR)
import ram_disk as rm  # noqa: E402

if SCALE == "10m":
    rm.SCALE, rm.CASE_TYPE, rm.N_DOCS, rm.READY_MULT = "10m", "Performance768D10M", 10_000_000, 4
    rm.VESPA_PROJECT = "vespa_ram10m"
    rm.CONF = {db: (c[0], c[1], c[2], [*rm.CONF[db][3], *(c[3] or [])]) for db, c in rm.CONF10.items()}
OUT = Path(f"{cfg.RESULTS_DIR}/machine_size/vespa_flush_{SCALE}_{LABEL}"); OUT.mkdir(parents=True, exist_ok=True)
rm.RUN = OUT / "run"; (rm.RUN / "vespa").mkdir(parents=True, exist_ok=True)
FP = f"{cfg.ENGINE_DIR}/footprint.py"; PY = f"{cfg.PY}"
DB, COLL = "vespa", rm.CONF["vespa"][0]
M = 2 ** 20


def fp(tag):
    f = OUT / f"footprint_{tag}.json"
    subprocess.run([PY, FP, "--db", "vespa", "--collection", COLL, "--phase", "loaded", "--out", str(f)],
                   stdout=open(OUT / "footprint.log", "a"), stderr=subprocess.STDOUT, timeout=1800)
    n = json.load(open(f))["native"]
    rm.log(f"  {tag}: metric {(n.get('native_disk_bytes') or 0)/M:,.1f} MiB | documents folder {(n.get('docdb_dir_bytes') or 0)/M:,.1f} MiB "
           f"(allocated {(n.get('docdb_dir_alloc_bytes') or 0)/M:,.1f}) | transaction log {(n.get('tls_bytes') or 0)/M:,.1f} MiB "
           f"(allocated {(n.get('tls_alloc_bytes') or 0)/M:,.1f}) | docs {n.get('docs')}")
    return n


ok = False
try:
    rm.log(f"##### Vespa flush check {SCALE} ({LABEL}), collection {COLL}")
    rm.stop_everything(); rm.wipe_test_data(DB); rm.drop_caches()
    if SCALE == "10m":
        rm.start_db(DB); rm.restore_10m(DB); rm.start_db(DB)
    else:
        rm.start_db(DB); time.sleep(rm.SETTLE_S); t0 = time.time()
        rm.vdbb(DB, "load", "load"); rm.log(f"  loaded in {time.time() - t0:.0f}s")
    rm.log(f"  ready after {rm.ready_full(DB, COLL)}s")
    before = fp("before_flush")
    rc, out = rm.ssh("docker exec vespa /opt/vespa/bin/vespa-proton-cmd --local triggerFlush", timeout=3600)
    rm.log(f"  triggerFlush rc {rc}: {out.strip()[:200]}")
    last, same = None, 0
    time.sleep(300)                                       # at least 5 min after the flush command before judging "settled"
    for _ in range(110):                                  # then up to 55 min: stop when the folders are unchanged 3 times in a row
        time.sleep(30)
        cur = rm.ssh("sudo sh -c 'du -sb /var/lib/docker/volumes/*vespa-var/_data/db/vespa/search/cluster.*/n0/documents "
                     "/var/lib/docker/volumes/*vespa-var/_data/db/vespa/search/cluster.*/n0/tls' | awk '{s+=$1} END {print s}'")[1].strip()
        same = same + 1 if cur == last else 0; last = cur
        if same >= 3:
            break
    after = fp("after_flush")
    (OUT / "result.json").write_text(json.dumps({"scale": SCALE, "label": LABEL, "before": before, "after": after}, indent=1))
    ok = True
except Exception as e:
    rm.log(f"  FAILED: {e!r}")
finally:
    try:
        rm.stop_db(DB); rm.wipe_test_data(DB); rm.restore(DB); rm.log("  Vespa stopped, test data deleted")
    except Exception as e:
        rm.log(f"  CLEANUP PROBLEM: {e!r}")
rm.log(f"##### Vespa flush check {SCALE} finished ok={ok}")
