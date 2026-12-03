#!/usr/bin/env python3
"""Build the result tables of a hybrid_msmarco.py run - exact values, one row per pass, nothing averaged or rounded.

Sources (the pipeline's own result files, copied to <run>/pipeline_results/<db>/ at the end of the run):
  load pass   : <collection>.json                         (total_vectors, total_time_sec, upsert latency stats)
  search pass : <collection>_<pass>_concurrency16/summary.json      (qps, p50/p90/p95/p99/mean/min/max latency, counts)
                <collection>_<pass>_concurrency16/correctness.json  (ndcg@k, map@k, recall@k)
RAM / disk : <run>/<db>/footprint_{baseline,after_load,after_search}.json (raw values; methods in README.md)

Outputs: RESULTS_PASSES.csv (every pass), RESULTS_FOOTPRINT.csv (every DB x phase), RESULTS.md (both tables).
"""
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.normpath(_os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "../engine")))
import cfg  # noqa: E402  (settings from config.sh)
import csv
import json
import sys
from pathlib import Path

run = Path(sys.argv[1])
pres = run / "pipeline_results"
if not pres.exists():
    pres = Path(f"{cfg.HYBRID_DIR}/results")  # run still in progress: read the live folder
MB = 1024 * 1024


def load_json(p):
    try:
        return json.load(open(p))
    except Exception:
        return None


passes = list(csv.DictReader(open(run / "passes.csv"))) if (run / "passes.csv").exists() else []
coll = {"endee": "hq_endee_int16", "milvus": "hq_milvus_hnsw_vecfield_fp16", "qdrant": "hq_qdrant_datatype_turbo16",
        "vespa": "hq_vespa_bfloat16", "redis": "hq_redis_float16"}

rows = []
entries = {}  # entry -> (db, collection), in run order
for p in passes:
    db = p["db"]
    entry = p.get("entry") or db  # runs before had one collection per DB
    c = p.get("collection") or coll.get(db, "")
    entries.setdefault(entry, (db, c))
    row = {"db": db, "config": p["label"], "pass": p["step"], "top_k": p["top_k"], "transport": p["transport"],
           "rep": p["rep"], "status": p["status"], "started": p["started"], "wall_s": p["wall_s"],
           "client_cpu_avg_pct": p.get("client_cpu_avg_pct", ""), "client_cpu_max_pct": p.get("client_cpu_max_pct", "")}
    if p["step"] == "load":
        idx = load_json(pres / db / f"{c}.json") or {}
        row["source"] = str((pres / db / f"{c}.json").relative_to(pres.parent)) if idx else "missing"
        row["total_vectors"] = idx.get("total_vectors", "")
        row["load_total_time_sec"] = idx.get("total_time_sec", "")
        row["insert_time_sec"] = idx.get("insert_time_sec", "")
        row["wait_for_index_sec"] = idx.get("wait_for_index_sec", "")
        for k, v in (idx.get("upsert_latency_ms") or {}).items():
            row[f"upsert_{k}_ms"] = v
    else:
        tag = f"search_k{p['top_k']}_{p['transport']}_{p['rep']}"
        d = pres / db / f"{c}_{tag}_concurrency16"
        summ, corr = load_json(d / "summary.json") or {}, load_json(d / "correctness.json") or {}
        row["source"] = str(d.relative_to(pres.parent)) if summ else "missing"
        for k, v in summ.items():  # every key of summary.json, unchanged (serial latencies + concurrent_* + qps)
            if k not in ("results", "concurrency"):
                row[k if k.startswith(("concurrent_", "qps")) else f"serial_{k}"] = v
        for k, v in corr.items():  # ndcg@k, map@k, recall@k exactly as written by the validation step
            row[k] = v
    rows.append(row)

fields = []
for r in rows:
    fields += [k for k in r if k not in fields]
with open(run / "RESULTS_PASSES.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=fields); w.writeheader(); w.writerows(rows)

# RAM / disk: raw values per phase, plus the per-collection figure each DB's method yields (exact bytes and MiB)
fp_rows = []
for entry, (db, cname) in entries.items():
    phases = {ph: load_json(run / entry / f"footprint_{ph}.json") for ph in ("baseline", "after_load", "after_search")}
    if not any(phases.values()):
        continue
    base = phases["baseline"] or {}
    for ph in ("after_load", "after_search"):
        cur = phases[ph] or {}
        nat = cur.get("native", {}) or {}
        r = {"db": db, "config": entry[len(db) + 1:] or entry, "collection": cname, "phase": ph}
        if db in ("qdrant", "milvus"):
            cn = "qdrant" if db == "qdrant" else "milvus-standalone"
            b, cc = base.get("cgroup", {}).get(cn, {}), cur.get("cgroup", {}).get(cn, {})
            r["heap_bytes"] = cc.get("anon", 0) - b.get("anon", 0) if cc and b else ""
            r["heap_plus_cache_bytes"] = (cc.get("anon", 0) + cc.get("file", 0) - b.get("anon", 0) - b.get("file", 0)
                                          if cc and b else "")
            r["ram_method"] = f"{cn} cgroup growth from fresh-start baseline (anon = heap, +file = page cache)"
            r["disk_bytes"] = nat.get("dir_bytes") if db == "qdrant" else nat.get("native_disk_bytes")
        elif db == "endee":
            bn = base.get("native", {}) or {}
            ok = nat.get("rss_anon_bytes") is not None and bn.get("rss_anon_bytes") is not None
            r["heap_bytes"] = nat["rss_anon_bytes"] - bn["rss_anon_bytes"] if ok else ""
            r["heap_plus_cache_bytes"] = (nat["rss_anon_bytes"] + nat["rss_file_bytes"] - bn["rss_anon_bytes"]
                                          - bn["rss_file_bytes"]) if ok else ""
            r["ram_method"] = "ndd process growth from fresh-start baseline (RssAnon = heap, +RssFile = mapped files)"
            r["disk_bytes"] = nat.get("native_disk_bytes")
            r["endee_memory_api"] = json.dumps(nat.get("endee_memory_api"))
        elif db == "redis":
            r["heap_bytes"] = nat.get("used_memory_bytes", "")
            r["heap_plus_cache_bytes"] = ""
            r["ram_method"] = "INFO used_memory (instance holds only this index)"
            r["disk_bytes"] = nat.get("native_disk_bytes")
        elif db == "vespa":
            r["heap_bytes"] = nat.get("native_ram_bytes", "")
            r["heap_plus_cache_bytes"] = ""
            r["ram_method"] = "proton documentdb memory_usage_allocated_bytes"
            r["disk_bytes"] = nat.get("native_disk_bytes")
        for k in ("heap_bytes", "heap_plus_cache_bytes", "disk_bytes"):
            r[k.replace("_bytes", "_MiB")] = round(r[k] / MB, 1) if isinstance(r.get(k), (int, float)) else ""
        r["segments"] = nat.get("segments", nat.get("loaded_segments", ""))
        r["source"] = str((run / entry / f"footprint_{ph}.json").relative_to(run))
        fp_rows.append(r)
fp_fields = []
for r in fp_rows:
    fp_fields += [k for k in r if k not in fp_fields]
with open(run / "RESULTS_FOOTPRINT.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=fp_fields); w.writeheader(); w.writerows(fp_rows)


def md_table(rs, cols):
    out = "| " + " | ".join(cols) + " |\n|" + "---|" * len(cols) + "\n"
    for r in rs:
        out += "| " + " | ".join(str(r.get(c, "")) for c in cols) + " |\n"
    return out


with open(run / "RESULTS.md", "w") as f:
    f.write(f"# Hybrid MS MARCO 8.8M - every pass, exact values\n\nRun: `{run}`  \n"
            "Values are copied unchanged from the pipeline's result files (column `source`); nothing is averaged.\n\n")
    f.write("## Load\n\n" + md_table([r for r in rows if r["pass"] == "load"],
                                     ["db", "config", "status", "total_vectors", "load_total_time_sec",
                                      "insert_time_sec", "wait_for_index_sec", "wall_s"]))
    sc = ["db", "config", "top_k", "transport", "rep", "status"] + \
         [k for k in fields if k.startswith(("ndcg@", "recall@", "map@"))] + \
         ["qps", "serial_p95_latency_ms", "serial_p99_latency_ms", "concurrent_p95_latency_ms",
          "concurrent_p99_latency_ms", "concurrent_avg_latency_ms", "serial_successful_queries",
          "serial_failed_queries", "concurrent_failed", "client_cpu_avg_pct", "client_cpu_max_pct"]
    f.write("\n## Searches\n\n" + md_table([r for r in rows if r["pass"] == "search"], sc))
    f.write("\n## RAM and disk\n\n" + md_table(fp_rows, ["db", "config", "phase", "heap_MiB", "heap_plus_cache_MiB", "disk_MiB",
                                                          "heap_bytes", "heap_plus_cache_bytes", "disk_bytes",
                                                          "segments", "ram_method"]))
print(f"{len(rows)} pass rows, {len(fp_rows)} footprint rows")
