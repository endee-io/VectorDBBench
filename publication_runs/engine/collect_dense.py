#!/usr/bin/env python3
"""Summarise a 1M run directory: every pass (p1 load+search, p2/p3 search only) with recall, ndcg, QPS, serial and
concurrent p99/p95, load duration, plus per-collection RAM / disk.   usage: collect_dense.py RUN_DIR"""
import csv, glob, json, os, sys

run = sys.argv[1]
MB = 1024 * 1024
passes, configs = [], []
for d in sorted(glob.glob(os.path.join(run, "*", "*"))):
    if not os.path.isdir(d):
        continue
    db, label = d.split(os.sep)[-2:]
    per = {}
    known = ("p1_load", "p2_search", "p3_search", "p4_search_grpc", "p5_search_grpc", "w0_warmup", "s1_search", "s2_search", "s3_search")
    for step in known:
        if not os.path.exists(os.path.join(d, step + ".status")) and step not in ("p1_load", "p2_search", "p3_search"):
            continue  # optional passes (Qdrant gRPC, search-only re-runs, warm-up)
        if step in ("p1_load", "p2_search", "p3_search") and not os.path.exists(os.path.join(d, step + ".status")) \
                and os.path.exists(os.path.join(d, "s1_search.status")):
            continue  # search-only run: no p1-p3
        st = open(os.path.join(d, step + ".status")).read().strip() if os.path.exists(os.path.join(d, step + ".status")) else "not run"
        row = {"db": db, "config": label, "pass": step, "status": st}
        f = os.path.join(d, step + ".result.json")
        if os.path.exists(f):
            r = json.load(open(f))["results"][0]
            m = r["metrics"]
            row.update(
                collection=r["task_config"]["db_config"].get("collection_name"),
                recall=m["recall"], ndcg=m["ndcg"], qps=m["qps"],
                concurrency=",".join(map(str, m["conc_num_list"])),
                serial_p99_ms=round(m["serial_latency_p99"] * 1e3, 2), serial_p95_ms=round(m["serial_latency_p95"] * 1e3, 2),
                conc_p99_ms=round(m["conc_latency_p99_list"][-1] * 1e3, 2) if m["conc_latency_p99_list"] else None,
                conc_p95_ms=round(m["conc_latency_p95_list"][-1] * 1e3, 2) if m["conc_latency_p95_list"] else None,
                conc_avg_ms=round(m["conc_latency_avg_list"][-1] * 1e3, 2) if m["conc_latency_avg_list"] else None,
                insert_s=m["insert_duration"], optimize_s=m["optimize_duration"], load_s=m["load_duration"],
                result_file=os.path.basename(f),
            )
        passes.append(row)
        per[step] = row
    fp = {}
    for ph in ("after_load", "after_search"):
        try:
            fp[ph] = json.load(open(os.path.join(d, f"footprint_{ph}.json"))).get("native", {})
        except Exception:
            fp[ph] = {}
    nat = fp["after_load"]
    ok = [per[s] for s in per if "recall" in per[s] and not s.endswith("grpc") and not s.startswith("w0")]   # REST/native, no warm-up
    okg = [per[s] for s in per if "recall" in per[s] and s.endswith("grpc")]         # Qdrant gRPC passes
    c = {"db": db, "config": label, "collection": ok[0].get("collection") if ok else None,
         "passes_ok": sum(1 for s in per.values() if s["status"] == "ok"),
         "load_s": per.get("p1_load", {}).get("load_s"), "insert_s": per.get("p1_load", {}).get("insert_s"),
         "optimize_s": per.get("p1_load", {}).get("optimize_s")}
    if ok:
        rec = [p["recall"] for p in ok]; q = [p["qps"] for p in ok]
        c.update(recall=round(sum(rec) / len(rec), 4), recall_spread=round(max(rec) - min(rec), 4),
                 qps=round(sum(q) / len(q), 1), qps_spread_pct=round((max(q) - min(q)) / (sum(q) / len(q)) * 100, 1),
                 serial_p99_ms=round(sum(p["serial_p99_ms"] for p in ok) / len(ok), 2),
                 serial_p95_ms=round(sum(p["serial_p95_ms"] for p in ok) / len(ok), 2),
                 conc_p99_ms=round(sum(p["conc_p99_ms"] for p in ok) / len(ok), 2),
                 conc_p95_ms=round(sum(p["conc_p95_ms"] for p in ok) / len(ok), 2))
    if okg:
        allrec = [p["recall"] for p in ok + okg]
        c.update(recall_grpc=round(sum(p["recall"] for p in okg) / len(okg), 4),
                 recall_spread=round(max(allrec) - min(allrec), 4),
                 qps_grpc=round(sum(p["qps"] for p in okg) / len(okg), 1),
                 serial_p99_grpc_ms=round(sum(p["serial_p99_ms"] for p in okg) / len(okg), 2),
                 conc_p99_grpc_ms=round(sum(p["conc_p99_ms"] for p in okg) / len(okg), 2))
    ram = nat.get("native_ram_bytes")
    ram_src = "db-reported" if ram else None
    c_heap = c_mapped = None
    if not ram and nat.get("process_rss_bytes"):  # endee: fresh ndd process per config -> RSS growth = this collection
        try:
            b0 = json.load(open(os.path.join(d, "footprint_baseline.json"))).get("native", {})
            ram = nat["process_rss_bytes"] - b0["process_rss_bytes"]
            ram_src = "ndd process RSS delta (restarted per config)"
            c_heap = (nat["rss_anon_bytes"] - b0["rss_anon_bytes"]) / MB
            c_mapped = (nat["rss_file_bytes"] - b0["rss_file_bytes"]) / MB
        except Exception:
            ram = None
    if not ram:  # qdrant / milvus: heap + page cache growth of the freshly restarted container, baseline -> after load
        try:
            b = json.load(open(os.path.join(d, "footprint_baseline.json")))["cgroup"]
            l = json.load(open(os.path.join(d, "footprint_after_load.json")))["cgroup"]
            main = next(iter(l))
            ram = (l[main]["anon"] + l[main]["file"]) - (b[main]["anon"] + b[main]["file"])
            ram_src = f"cgroup anon+file delta ({main})"
        except Exception:
            ram = None
    disk = nat.get("native_disk_bytes") or nat.get("dir_bytes")
    if not disk and nat.get("data_dir_bytes"):  # endee fallback: growth of the data dir during this config's load
        try:
            disk = nat["data_dir_bytes"] - json.load(open(os.path.join(d, "footprint_baseline.json")))["native"]["data_dir_bytes"]
        except Exception:
            pass
    c.update(ram_mb=round(ram / MB, 1) if ram else None, disk_mb=round(disk / MB, 1) if disk else None,
             ram_after_search_mb=round(fp["after_search"]["native_ram_bytes"] / MB, 1) if fp["after_search"].get("native_ram_bytes") else None,
             redis_index_only_mb=round(nat["index_only_bytes"] / MB, 1) if nat.get("index_only_bytes") else None,
             ram_source=ram_src,
             endee_api_mem_mb=round(sum(nat["endee_memory_api"]["mem"].values()) / MB, 1) if "mem" in nat.get("endee_memory_api", {}) else None,
             endee_api_disk_mb=round(sum(nat["endee_memory_api"]["disk"].values()) / MB, 1) if "disk" in nat.get("endee_memory_api", {}) else None,
             endee_heap_mb=round(c_heap, 1) if db == "endee" and ram else None,
             endee_mapped_files_mb=round(c_mapped, 1) if db == "endee" and ram else None, docs=nat.get("num_docs") or nat.get("docs") or nat.get("points") or nat.get("loaded_rows"))
    configs.append(c)

base = {}
for c in configs:
    if c["config"] in ("float32", "float", "fp32", "hnsw_fp32") and c.get("recall") is not None:
        base[c["db"]] = c
for c in configs:
    b = base.get(c["db"])
    if b and c.get("recall") is not None:
        c["recall_vs_float"] = round(c["recall"] - b["recall"], 4)
        if c.get("ram_mb") and b.get("ram_mb"):
            c["ram_vs_float"] = round(c["ram_mb"] / b["ram_mb"], 2)

pcols = ["db", "config", "pass", "status", "collection", "recall", "ndcg", "qps", "concurrency", "serial_p99_ms", "serial_p95_ms",
         "conc_p99_ms", "conc_p95_ms", "conc_avg_ms", "insert_s", "optimize_s", "load_s", "result_file"]
ccols = ["db", "config", "collection", "passes_ok", "recall", "recall_vs_float", "recall_spread", "qps", "qps_spread_pct", "serial_p99_ms",
         "serial_p95_ms", "conc_p99_ms", "conc_p95_ms", "qps_grpc", "recall_grpc", "serial_p99_grpc_ms", "conc_p99_grpc_ms", "load_s", "insert_s", "optimize_s", "ram_mb", "ram_vs_float", "ram_after_search_mb",
         "disk_mb", "ram_source", "endee_heap_mb", "endee_mapped_files_mb", "endee_api_mem_mb", "endee_api_disk_mb", "redis_index_only_mb", "docs"]
for name, cols, rows in (("passes.csv", pcols, passes), ("summary.csv", ccols, configs)):
    with open(os.path.join(run, name), "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=cols, extrasaction="ignore"); w.writeheader(); w.writerows(rows)

def md(cols, rows):
    out = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    out += ["| " + " | ".join("" if r.get(k) is None else str(r.get(k)) for k in cols) + " |" for r in rows]
    return "\n".join(out)

text = (f"# 1M run summary ({os.path.basename(run.rstrip('/'))})\n\n"
        "Per config: averages over the 3 passes (p1 = load + search, p2/p3 = search only on the same collection); Qdrant also has "
        "p4/p5 = the same searches over gRPC (`*_grpc` columns; the other columns are REST); "
        "`*_spread` = max - min across passes. RAM/disk measured right after the load (Redis: used_memory and RDB size; "
        "Vespa: proton per-schema memory and disk). Latencies in ms; concurrent latencies are at the run's concurrency.\n\n"
        "## Per config\n\n" + md(ccols, configs) + "\n\n## Every pass\n\n" + md(pcols, passes) + "\n")
open(os.path.join(run, "summary.md"), "w").write(text)
print(text)
