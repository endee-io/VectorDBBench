#!/usr/bin/env python3
"""Summary of the memory-tier test . Reads the ram_disk run folders ram10m_<type>_<GB>g_run and the
Endee page-cache checks, plus the 64 GB reference run (the 64 GB run of test 5).
Writes SUMMARY.md and summary.csv into the given output folder. Values are copied from the run files unchanged."""
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.normpath(_os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "../engine")))
import cfg  # noqa: E402  (settings from config.sh)
import csv, glob, json, os, sys
from pathlib import Path

OUT = Path(sys.argv[1]); RUNS = Path(cfg.RESULTS_DIR) / "ram_and_disk"
M = 2 ** 20
REF = {"endee": RUNS / "ram_10m", "default": RUNS / "ram_10m"}


def one(run, db):
    d = run / db; r = {"run": run.name, "db": db, "done": (d / "DONE").exists()}
    for ph in ("after_restore", "steady", "steady_2", "steady_3"):
        f = d / f"{ph}.json"
        if not f.exists():
            continue
        j = json.load(open(f)); cg = list(j["cgroups"].values())[0]; st = cg.get("stat", {})
        r[f"{ph}_total_MiB"] = round(cg["memory.current"] / M, 1); r[f"{ph}_heap_MiB"] = round(st.get("anon", 0) / M, 1)
        r[f"{ph}_pagecache_MiB"] = round(st.get("file", 0) / M, 1); r[f"{ph}_peak_MiB"] = round(cg.get("memory.peak", 0) / M, 1)
        if "step" in j and isinstance(j["step"], dict):
            s = j["step"]; r[f"{ph}_recall"] = s.get("recall"); r[f"{ph}_qps"] = s.get("qps")
            r[f"{ph}_p99_ms"] = round((s.get("serial_p99_s") or 0) * 1000, 1); r[f"{ph}_failed_calls"] = s.get("failed_calls")
        if ph == "after_restore":
            r["ready_after_s"] = j.get("ready_after_s")
    return r


rows = []
TIER = {"8g": ("8 GB c7i.xlarge (4 vCPU)", "8"), "16g": ("16 GB c7i.2xlarge", "16"), "32g": ("32 GB m7i.2xlarge", "32")}
for run in sorted(RUNS.glob("ram10m_c7i_8g_*")) + sorted(RUNS.glob("ram10m_c7i_16g_*")) + sorted(RUNS.glob("ram10m_m7i_32g_*")):
    t = run.name.split("_")[2]
    for db in ("endee", "qdrant", "milvus", "vespa", "redis"):
        if (run / db).exists():
            rows.append({"tier": TIER[t][0], "gb": TIER[t][1], **one(run, db)})
for db in ("endee", "qdrant", "milvus", "vespa", "redis"):
    run = REF["endee"] if db == "endee" else REF["default"]
    if (run / db).exists():
        rows.append({"tier": "64 GB r7i.2xlarge (reference, )", **one(run, db)})
for r in rows:
    oom = OUT / f"oom_{r.get('gb', '64')}g_{r['db']}.txt"
    r["kernel_oom"] = oom.read_text().strip().replace("\n", " | ")[:300] if oom.exists() and oom.stat().st_size else ""
cols = sorted({k for r in rows for k in r}, key=lambda k: (k not in ("tier", "db", "done", "run"), k))
with open(OUT / "summary.csv", "w", newline="") as fh:
    w = csv.DictWriter(fh, cols); w.writeheader(); w.writerows(rows)

L = ["# Memory-tier test - 10M collections on 8 (4 vCPU) / 16 / 32 / 64 GB (8 vCPU)", "", "64 GB reference rows (RAM runs) have only pass 1 (cold) and pass 2.", "",
     "Pass 1 = cold (first pass after start, for information); passes 2 and 3 = the proper measurements (not averaged).", "",
     "| Tier | DB | Ran | Ready (s) | QPS cold | Recall pass 2 | QPS pass 2 | p99 pass 2 (ms) | Recall pass 3 | QPS pass 3 | p99 pass 3 (ms) | Total RAM (MiB) | Heap | Page cache | Kernel OOM |",
     "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
for r in rows:
    last = "steady_3" if r.get("steady_3_total_MiB") is not None else "steady_2"
    L.append(f"| {r['tier']} | {r['db']} | {'yes' if r['done'] else 'NO'} | {r.get('ready_after_s', '')} | {r.get('steady_qps', '')} | "
             f"{r.get('steady_2_recall', '')} | {r.get('steady_2_qps', '')} | {r.get('steady_2_p99_ms', '')} | "
             f"{r.get('steady_3_recall', '')} | {r.get('steady_3_qps', '')} | {r.get('steady_3_p99_ms', '')} | "
             f"{r.get(last + '_total_MiB', '')} | {r.get(last + '_heap_MiB', '')} | {r.get(last + '_pagecache_MiB', '')} | {'yes' if r['kernel_oom'] else ''} |")
L += ["", "## Endee page cache by file (mincore)", ""]
for pc in sorted(Path(f"{cfg.RESULTS_DIR}/machine_size").glob("pagecache_*/pagecache.json")):
    j = json.load(open(pc)); c = j["cgroup"]
    L.append(f"- **{j['label']}**: cgroup total {c['current']/M:,.0f} MiB, heap {c.get('anon',0)/M:,.0f}, page cache {c.get('file',0)/M:,.0f} "
             f"(mapped {c.get('file_mapped',0)/M:,.0f})")
    for f in j["files"][:6]:
        L.append(f"  - {f['file']}: {f['size']/M:,.1f} MiB, in page cache {f['cached']/M:,.1f} MiB")
(OUT / "SUMMARY.md").write_text("\n".join(L) + "\n")
print("\n".join(L))
