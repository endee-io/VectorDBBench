#!/usr/bin/env python3
"""Tables for a RAM 1M run:  ram_summary.py RUN_DIR   ->  RUN_DIR/summary.md, phases.csv, publish.csv, RAM_1M.xlsx

All values come from the measurement JSONs unchanged (bytes); MiB = bytes / 1,048,576.
  heap (anon)        cgroup memory.stat anon         memory only the DB owns, cannot be dropped (no swap)
  page cache (file)  cgroup memory.stat file         data files held in RAM (read or memory-mapped); Linux can drop it
  of which mapped    cgroup memory.stat file_mapped  part of 'file' that is memory-mapped into the DB process
  kernel             cgroup memory.stat kernel       kernel memory charged to the DB (page tables, slab, sockets, ...)
  total              cgroup memory.current           everything charged to the DB = what it occupies in RAM
  peak               cgroup memory.peak / 1 s samples
Growth = value - baseline (fresh start, empty DB).
"""
import csv
import json
import sys
from pathlib import Path

RUN = Path(sys.argv[1])
DBS = ["endee", "milvus", "qdrant", "vespa", "redis"]
PHASES = ["baseline", "after_load", "after_search_hot", "after_restart", "after_restore", "steady", "steady_2"]
MAIN = {"endee": "ndd", "milvus": "milvus-standalone", "qdrant": "qdrant", "vespa": "vespa", "redis": "redis"}
DESC = {"endee": "Endee int16", "milvus": "Milvus HNSW BFLOAT16 field", "qdrant": "Qdrant turbo16",
        "vespa": "Vespa bfloat16", "redis": "Redis FLOAT16"}
MiB = 1048576


def load(db, phase):
    p = RUN / db / f"{phase}.json"
    return json.load(open(p)) if p.exists() else None


def cg_vals(cg):
    st = cg["stat"]
    procs = cg.get("procs", [])
    return {"total": cg["memory.current"], "anon": st.get("anon"), "file": st.get("file"), "file_mapped": st.get("file_mapped"),
            "shmem": st.get("shmem"), "kernel": st.get("kernel"), "sock": st.get("sock"), "file_dirty": st.get("file_dirty"),
            "active_file": st.get("active_file"), "inactive_file": st.get("inactive_file"),
            "peak_since_start": cg["memory.peak"],
            "procs_rss": sum(p.get("VmRSS", 0) for p in procs), "procs_rss_anon": sum(p.get("RssAnon", 0) for p in procs),
            "procs_rss_file": sum(p.get("RssFile", 0) for p in procs), "procs_pss": sum(p.get("smaps_Pss", 0) for p in procs),
            "procs_hwm_max": max([p.get("VmHWM", 0) for p in procs] or [0]),
            "top_process": max(procs, key=lambda p: p.get("VmRSS", 0))["comm"] if procs else ""}


def native_txt(db, n):
    if not n:
        return ""
    if "error" in n:
        return "error: " + n["error"][:80]
    if db == "redis":
        return (f"used_memory {n.get('used_memory', 0)/MiB:.1f} MiB, used_memory_rss {n.get('used_memory_rss', 0)/MiB:.1f} MiB, "
                f"index {n.get('index_total_bytes', 0)/MiB:.1f} MiB (vector {n.get('vector_index_bytes', 0)/MiB:.1f})")
    if db == "vespa":
        return f"proton documentdb memory {(n.get('native_ram_bytes') or 0)/MiB:.1f} MiB, docs {n.get('docs')}"
    if db == "endee":
        api = n.get("endee_memory_api") or {}
        parts = [f"{k} {v/MiB:.1f} MiB" for k, v in api.items() if isinstance(v, (int, float)) and "bytes" in k]
        return "Endee memory API: " + (", ".join(parts) or json.dumps(api)[:120])
    if db == "milvus":
        return f"query segments {n.get('loaded_segments')}, rows {n.get('loaded_rows')}"
    if db == "qdrant":
        cfg = (n.get("config") or {}).get("params", {}).get("vectors", {})
        return f"points {n.get('points')}, segments {n.get('segments')}, vectors config {json.dumps(cfg)[:120]}"
    return json.dumps(n)[:150]


phase_rows, pub_rows = [], []
for db in DBS:
    if not (RUN / db).exists():
        continue
    base = load(db, "baseline")
    b = cg_vals(base["cgroups"][MAIN[db]]) if base else {}
    for ph in PHASES:
        m = load(db, ph)
        if not m:
            continue
        for cname, cg in m["cgroups"].items():
            v = cg_vals(cg)
            bb = cg_vals(base["cgroups"][cname]) if base and cname in base["cgroups"] else {}
            step = m.get("step") or {}
            phase_rows.append({
                "db": db, "phase": ph, "cgroup": cname, "main": cname == MAIN[db],
                **{f"{k}_bytes": v[k] for k in ("total", "anon", "file", "file_mapped", "kernel", "shmem", "sock",
                                               "file_dirty", "active_file", "inactive_file", "peak_since_start",
                                               "procs_rss", "procs_rss_anon", "procs_rss_file", "procs_pss", "procs_hwm_max")},
                "growth_total_bytes": (v["total"] - bb["total"]) if bb else None,
                "growth_anon_bytes": (v["anon"] - bb["anon"]) if bb else None,
                "growth_file_bytes": (v["file"] - bb["file"]) if bb else None,
                "top_process": v["top_process"],
                "recall": step.get("recall"), "qps": step.get("qps"),
                "native": native_txt(db, m.get("native")) if cname == MAIN[db] else "",
                "time": m["time"]})
    st, ld, s2 = load(db, "steady"), load(db, "after_load"), load(db, "steady_2")
    if not st:
        continue
    v = cg_vals(st["cgroups"][MAIN[db]])
    disk = json.load(open(RUN / db / "disk.json")) if (RUN / db / "disk.json").exists() else {}
    pl = (ld or {}).get("sampled_peak_during_load", {}).get(MAIN[db], {})
    ps = (s2 or {}).get("sampled_peak_during_searches", {}).get(MAIN[db], {})
    others = {c: cg_vals(cg)["total"] for c, cg in st["cgroups"].items() if c != MAIN[db]}
    pub_rows.append({
        "db": db, "config": DESC[db],
        "heap_anon_MiB": v["anon"] / MiB, "page_cache_file_MiB": v["file"] / MiB, "of_which_mapped_MiB": v["file_mapped"] / MiB,
        "kernel_MiB": v["kernel"] / MiB, "total_MiB": v["total"] / MiB,
        "baseline_total_MiB": b.get("total", 0) / MiB, "baseline_anon_MiB": b.get("anon", 0) / MiB,
        "growth_heap_MiB": (v["anon"] - b.get("anon", 0)) / MiB, "growth_total_MiB": (v["total"] - b.get("total", 0)) / MiB,
        "peak_during_load_MiB": (ld["cgroups"][MAIN[db]]["memory.peak"] / MiB) if ld else None,
        "peak_heap_during_load_MiB": pl.get("anon", 0) / MiB if pl else None,
        "peak_during_searches_MiB": ps.get("current", 0) / MiB if ps else None,
        "process_rss_MiB": v["procs_rss"] / MiB, "process_rss_anon_MiB": v["procs_rss_anon"] / MiB,
        "process_rss_file_MiB": v["procs_rss_file"] / MiB,
        "other_containers_MiB": "; ".join(f"{c} {x/MiB:.1f}" for c, x in others.items()),
        "disk_MiB": disk.get("bytes", 0) / MiB,
        "recall_steady": (st.get("step") or {}).get("recall"), "qps_steady": (st.get("step") or {}).get("qps"),
        "native": native_txt(db, st.get("native"))})

with open(RUN / "phases.csv", "w", newline="") as f:
    if phase_rows:
        w = csv.DictWriter(f, fieldnames=list(phase_rows[0])); w.writeheader(); w.writerows(phase_rows)
with open(RUN / "publish.csv", "w", newline="") as f:
    if pub_rows:
        w = csv.DictWriter(f, fieldnames=list(pub_rows[0])); w.writeheader(); w.writerows(pub_rows)

fmt = lambda x: "" if x is None else (f"{x:,.1f}" if isinstance(x, float) else str(x))
SCALE = (RUN / "scale.txt").read_text().strip() if (RUN / "scale.txt").exists() else "1m"
md = [f"# RAM, Cohere {SCALE.upper()} dense - {RUN.name}", "",
      ("Steady state = DB restarted (page cache dropped), one search pass, idle 30 s." if SCALE == "1m" else
       "Steady state = collection restored from its S3 backup, page cache dropped, DB started, one search pass, idle 30 s. "
       "No load peak at 10M (restored, not loaded).") + " MiB. Source: the DB's cgroup (kernel).", "",
      "| DB | heap (anon) | page cache (file) | of which mmapped | kernel | **total** | growth heap | growth total | peak during load | peak during searches | disk | recall / QPS |",
      "|---|---|---|---|---|---|---|---|---|---|---|---|"]
for r in pub_rows:
    md.append(f"| {r['config']} | {fmt(r['heap_anon_MiB'])} | {fmt(r['page_cache_file_MiB'])} | {fmt(r['of_which_mapped_MiB'])} | "
              f"{fmt(r['kernel_MiB'])} | **{fmt(r['total_MiB'])}** | {fmt(r['growth_heap_MiB'])} | {fmt(r['growth_total_MiB'])} | "
              f"{fmt(r['peak_during_load_MiB'])} | {fmt(r['peak_during_searches_MiB'])} | {fmt(r['disk_MiB'])} | "
              f"{fmt(r['recall_steady'])} / {fmt(r['qps_steady'])} |")
md += ["", "DB's own numbers (cross-check): "] + [f"- {r['config']}: {r['native']}" for r in pub_rows]
md += ["", "Other containers of a DB (not in the table): "] + [f"- {r['config']}: {r['other_containers_MiB']}" for r in pub_rows if r["other_containers_MiB"]]
md += ["", "Every phase and every value: phases.csv / RAM_1M.xlsx"]
(RUN / "summary.md").write_text("\n".join(md) + "\n")
print("\n".join(md))

try:
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment
except ImportError:
    print("(openpyxl not available - no xlsx)"); sys.exit(0)
wb = Workbook()
ws = wb.active; ws.title = "README"
readme = [
    (f"RAM, Cohere {SCALE.upper()} dense (768-D), best precision per DB", ""),
    ("Run", str(RUN)),
    ("Method", "Each DB alone on the host, started fresh on an empty data folder (original data renamed aside, restored "
               "after). Endee runs inside its own systemd scope so ALL DBs are read from the same kernel counters (cgroup v2). "
               "OS page cache dropped before every start."),
    ("Phases", "baseline (fresh, empty) -> after_load (load incl. index build, idle 60 s) -> after_search_hot (1 search pass) "
               "-> after_restart (restart, page cache dropped, collection ready, idle 60 s, no query) -> steady (1 search pass, "
               "idle 30 s) -> steady_2 (2nd pass). Publish = steady."),
    ("heap (anon)", "cgroup memory.stat 'anon': memory the DB allocated itself. Must stay in RAM (no swap)."),
    ("page cache (file)", "cgroup memory.stat 'file': data files kept in RAM (read or memory-mapped). Linux can drop it under "
                          "pressure (the DB then reads from disk = slower)."),
    ("of which mmapped", "memory.stat 'file_mapped': part of 'file' mapped into the DB process (e.g. Qdrant vectors/graph, "
                         "Endee MDBX, Milvus raw vectors)."),
    ("kernel", "memory.stat 'kernel': kernel memory charged to the DB (page tables, slab, ...)."),
    ("total", "memory.current: everything charged to the DB = heap + page cache + kernel (+ shmem)."),
    ("growth", "value minus baseline (fresh start, empty DB) = what the 1M collection costs."),
    ("peak during load", "memory.peak at the end of the load (highest total since the DB started)."),
    ("htop / free", "htop RES of a process = RssAnon + RssFile (+RssShmem) of that process; free 'used' ~ anon of all "
                    "processes, 'buff/cache' = page cache. Process values are in the sheet 'Phases' (procs_*)."),
    ("Milvus", "Main row = milvus-standalone; etcd and minio (metadata / object storage) are listed separately."),
    ("Vespa", "One container: config server + query container (JVM) + proton (content node)."),
]
for r in readme:
    ws.append(r)
ws.column_dimensions["A"].width = 22; ws.column_dimensions["B"].width = 140
for row in ws.iter_rows(min_row=1, max_row=ws.max_row):
    row[1].alignment = Alignment(wrap_text=True, vertical="top")
    row[0].font = Font(bold=True)


def sheet(title, rows, num_fmt="#,##0.0"):
    s = wb.create_sheet(title)
    if not rows:
        return
    s.append(list(rows[0]))
    for c in s[1]:
        c.font = Font(bold=True, color="FFFFFF"); c.fill = PatternFill("solid", fgColor="305496")
    for r in rows:
        s.append([v if not isinstance(v, bool) else str(v) for v in r.values()])
    for col in s.iter_cols(min_row=2):
        for c in col:
            if isinstance(c.value, float):
                c.number_format = num_fmt
    for i, k in enumerate(rows[0], 1):
        s.column_dimensions[s.cell(row=1, column=i).column_letter].width = max(12, min(45, len(k) + 2))
    s.freeze_panes = "C2"


sheet("Publish (steady, MiB)", pub_rows)
ph = [{k: (v / MiB if k.endswith("_bytes") and isinstance(v, int) else v) for k, v in r.items()} for r in phase_rows]
ph = [{(k[:-6] + "_MiB" if k.endswith("_bytes") else k): v for k, v in r.items()} for r in ph]
sheet("Phases (MiB)", ph)
wb.save(RUN / f"RAM_{SCALE.upper()}.xlsx")
print("wrote", RUN / f"RAM_{SCALE.upper()}.xlsx")
