#!/usr/bin/env python3
"""Runs ON THE DB HOST (sent over ssh: `sudo python3 - <cgroup paths...> < ram_remote.py`), prints one JSON object.

For every cgroup path given (e.g. /system.slice/docker-<id>.scope or /system.slice/ndd-ram1m-<ts>.scope):
  memory.current / memory.peak / memory.swap.current / memory.max   (kernel cgroup v2 accounting)
  memory.stat                                                        (anon, file, file_mapped, file_dirty, shmem, kernel, slab, sock, ...)
  every process in the cgroup: /proc/<pid>/status (VmRSS, RssAnon, RssFile, RssShmem, VmHWM, VmSwap)
                               /proc/<pid>/smaps_rollup (Pss, Pss_Anon, Pss_File, Pss_Shmem, ...)
plus the host's /proc/meminfo (what `free` shows). Values in bytes. Nothing is changed on the host.
"""
import json
import os
import sys


def rd(path):
    try:
        with open(path) as f:
            return f.read()
    except Exception:
        return None


STATUS_KEYS = ("VmRSS", "RssAnon", "RssFile", "RssShmem", "VmHWM", "VmSwap", "VmSize")
SMAPS_KEYS = ("Rss", "Pss", "Pss_Anon", "Pss_File", "Pss_Shmem", "Anonymous", "Private_Clean", "Private_Dirty",
              "Shared_Clean", "Shared_Dirty", "AnonHugePages", "Swap", "Locked")

out = {}
for cg in sys.argv[1:]:
    base = "/sys/fs/cgroup" + cg
    d = {"path": cg, "exists": os.path.isdir(base)}
    for f in ("memory.current", "memory.peak", "memory.swap.current", "memory.max"):
        v = rd(f"{base}/{f}")
        v = v.strip() if v else None
        d[f] = int(v) if v and v.isdigit() else v
    stat = rd(f"{base}/memory.stat") or ""
    d["stat"] = {p[0]: int(p[1]) for p in (l.split() for l in stat.splitlines()) if len(p) == 2}
    pids = set()
    for root, _dirs, _files in os.walk(base):
        pids |= {int(x) for x in (rd(root + "/cgroup.procs") or "").split()}
    procs = []
    for pid in sorted(pids):
        st = rd(f"/proc/{pid}/status")
        if not st:
            continue
        p = {"pid": pid, "comm": (rd(f"/proc/{pid}/comm") or "").strip(),
             "cmd": (rd(f"/proc/{pid}/cmdline") or "").replace("\0", " ").strip()[:200]}
        for line in st.splitlines():
            k = line.split(":")[0]
            if k in STATUS_KEYS:
                p[k] = int(line.split()[1]) * 1024
        for line in (rd(f"/proc/{pid}/smaps_rollup") or "").splitlines()[1:]:
            k = line.split(":")[0]
            if k in SMAPS_KEYS:
                p["smaps_" + k] = int(line.split()[1]) * 1024
        procs.append(p)
    d["procs"] = procs
    out[cg] = d

mi = {}
for line in open("/proc/meminfo"):
    parts = line.split()
    if len(parts) >= 2:
        mi[parts[0].rstrip(":")] = int(parts[1]) * 1024
out["_host_meminfo"] = {k: mi.get(k) for k in ("MemTotal", "MemFree", "MemAvailable", "Buffers", "Cached", "Shmem",
                                               "AnonPages", "Mapped", "Slab", "SReclaimable", "Dirty", "SwapTotal",
                                               "SwapFree", "AnonHugePages")}
out["_host_used_like_free"] = (mi["MemTotal"] - mi["MemFree"] - mi.get("Buffers", 0) - mi.get("Cached", 0)
                               - mi.get("SReclaimable", 0))
print(json.dumps(out))
