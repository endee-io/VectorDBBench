#!/usr/bin/env python3
"""Endee 10M page-cache check .
Answers: of Endee's page cache (cgroup 'file'), how much belongs to which file? Restores e10m_int16_labels from S3 (ram_disk.py
helpers), starts ndd in its own cgroup scope, runs two search passes (warm-up + measured), then for EVERY file in the
collection folder counts the pages resident in the page cache with mincore() (Python ctypes on the server, no install).
Also records cgroup memory.current / anon / file / file_mapped. The restored copy is deleted at the end.
usage: page_cache_check.py <label>      (label = e.g. c7i_16g, m7i_32g, r7i_64g)
"""
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.normpath(_os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "../engine")))
import cfg  # noqa: E402  (settings from config.sh)
import json, os, sys, time
from pathlib import Path

LABEL = sys.argv[1]
RAMDIR = Path(f"{cfg.ENGINE_DIR}/ram_disk")
sys.path.insert(0, str(RAMDIR)); os.chdir(RAMDIR)
os.environ.pop("RAM_ENDEE_EXTRA_ENV", None)
import ram_disk as rm  # noqa: E402

rm.SCALE, rm.CASE_TYPE, rm.N_DOCS, rm.READY_MULT = "10m", "Performance768D10M", 10_000_000, 4
rm.ENDEE_DATA = f"{cfg.NDD_DIR}/data_pagecache_check"
rm.CONF = {db: (c[0], c[1], c[2], [*rm.CONF[db][3], *(c[3] or [])]) for db, c in rm.CONF10.items()}
OUT = Path(f"{cfg.RESULTS_DIR}/machine_size/pagecache_{LABEL}"); OUT.mkdir(parents=True, exist_ok=True)
rm.RUN = OUT / "run"; (rm.RUN / "endee").mkdir(parents=True, exist_ok=True)
DB, COLL = "endee", rm.CONF["endee"][0]

MINCORE = r'''
import ctypes, ctypes.util, json, os, sys
libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
libc.mmap.restype = ctypes.c_void_p
libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_long]
libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
PS = os.sysconf("SC_PAGE_SIZE"); res = []
for root, _, files in os.walk(sys.argv[1]):
    for f in files:
        p = os.path.join(root, f); size = os.path.getsize(p); cached = 0
        if size:
            fd = os.open(p, os.O_RDONLY)
            addr = libc.mmap(None, size, 1, 1, fd, 0)          # PROT_READ, MAP_SHARED
            if addr not in (None, ctypes.c_void_p(-1).value):
                n = (size + PS - 1) // PS; vec = (ctypes.c_ubyte * n)()
                if libc.mincore(addr, size, vec) == 0:
                    cached = sum(1 for b in vec if b & 1) * PS
                libc.munmap(addr, size)
            os.close(fd)
        res.append({"file": p[len(sys.argv[1]) + 1:], "size": size, "cached": min(cached, size)})
print(json.dumps(sorted(res, key=lambda x: -x["cached"])))
'''


def cg(cgs):
    p = list(cgs.values())[0]
    out = rm.ssh(f"cat /sys/fs/cgroup{p}/memory.current; grep -E '^(anon|file|file_mapped|kernel) ' /sys/fs/cgroup{p}/memory.stat")[1].split("\n")
    d = {"current": int(out[0])}
    for line in out[1:]:
        k, v = line.split(); d[k] = int(v)
    return d


ok = False
try:
    rm.log(f"##### Endee page-cache check ({LABEL}): host {rm.ssh('nproc; free -g | sed -n 2p')[1].replace(chr(10), ' | ')}")
    rm.stop_everything(); rm.wipe_test_data(DB); rm.drop_caches()
    rm.start_db(DB); rm.restore_10m(DB); rm.drop_caches()
    cgs = rm.start_db(DB); rm.ready_full(DB, COLL); time.sleep(30)
    rm.vdbb(DB, "warmup", "search")
    st = rm.vdbb(DB, "measured", "search"); time.sleep(30)
    coll_dir = rm.ssh(f"find {rm.ENDEE_DATA} -mindepth 1 -maxdepth 3 -type d -name '{COLL}' | head -1")[1].strip()
    rc, out = rm.ssh(f"sudo python3 - {coll_dir}", inp=MINCORE, timeout=1800)
    files = json.loads(out)
    res = {"label": LABEL, "collection_dir": coll_dir, "cgroup": cg(cgs), "files": files, "search_step": st,
           "host": rm.ssh("nproc; grep MemTotal /proc/meminfo")[1]}
    (OUT / "pagecache.json").write_text(json.dumps(res, indent=1))
    M = 2 ** 20; c = res["cgroup"]
    rm.log(f"  cgroup: current {c['current']/M:,.0f} MiB | heap(anon) {c.get('anon',0)/M:,.0f} | page cache(file) {c.get('file',0)/M:,.0f} "
           f"| mapped {c.get('file_mapped',0)/M:,.0f}")
    for f in files[:12]:
        rm.log(f"  file {f['file']:50s} size {f['size']/M:10,.1f} MiB  in page cache {f['cached']/M:10,.1f} MiB")
    rm.log(f"  all files in page cache: {sum(f['cached'] for f in files)/M:,.1f} MiB of {sum(f['size'] for f in files)/M:,.1f} MiB")
    ok = True
except Exception as e:
    rm.log(f"  FAILED: {e!r}")
finally:
    try:
        rm.stop_db(DB); rm.wipe_test_data(DB); rm.log("  restored copy deleted")
    except Exception as e:
        rm.log(f"  CLEANUP PROBLEM: {e!r}")
rm.log(f"##### Endee page-cache check {LABEL} finished ok={ok}")
