#!/usr/bin/env python3
"""Tables for a filter run (filters.sh):  usage: collect_filters.py RUN_DIR
  passes.csv     every step (p0_load + every search pass), exact values from the result JSONs
  footprint.csv  RAM / disk per DB (baseline, after_load, after_search; raw numbers from footprint.py)
  summary.md     mean of the passes per DB x setting x filter (load pass excluded)"""
import csv, glob, json, os, re, sys
from collections import defaultdict

run = sys.argv[1]
STEP_RE = re.compile(r"^(?:([a-z0-9]+)_)?(label|int)_([0-9.]+)p_s(\d+)$")
passes, fps = [], []
for d in sorted(glob.glob(os.path.join(run, "*", "*"))):
    if not os.path.isdir(d):
        continue
    db, label = d.split(os.sep)[-2:]
    for sf in sorted(glob.glob(os.path.join(d, "*.status")), key=os.path.getmtime):
        st = os.path.basename(sf)[:-7]
        row = {"db": db, "step": st, "status": open(sf).read().strip()}
        m = STEP_RE.match(st)
        if st == "p0_load":
            row.update(setting="default", filter="label", rate_pct=1.0, match_pct=1.0, rep="load")
        elif re.match(r"^dense_s(\d+)$", st):    # plain dense search (no filter) on the label-loaded collection
            row.update(setting="default", filter="dense", rate_pct=None, match_pct=100.0, rep=int(st.split("_s")[1]))
        elif m:
            tuned, kind, p, rep = m.groups()
            p = float(p)
            row.update(setting={None: "default", "tuned": "vespa_tuned", "acorn": "qdrant_acorn", "iter": "milvus_iterative_filter",
                             "adhoc": "redis_adhoc_bf"}.get(tuned, f"endee_{tuned}"), filter=kind, rate_pct=p,
                       match_pct=p if kind == "label" else round(100 - p, 3), rep=int(rep))
        f = os.path.join(d, st + ".result.json")
        if os.path.exists(f):
            r = json.load(open(f))["results"][0]
            mt = r["metrics"]
            row.update(
                collection=r["task_config"]["db_config"].get("collection_name"),
                recall=mt["recall"], ndcg=mt["ndcg"], qps=mt["qps"],
                serial_p99_ms=round(mt["serial_latency_p99"] * 1e3, 3), serial_p95_ms=round(mt["serial_latency_p95"] * 1e3, 3),
                conc_p99_ms=round(mt["conc_latency_p99_list"][-1] * 1e3, 3) if mt["conc_latency_p99_list"] else None,
                conc_p95_ms=round(mt["conc_latency_p95_list"][-1] * 1e3, 3) if mt["conc_latency_p95_list"] else None,
                conc_avg_ms=round(mt["conc_latency_avg_list"][-1] * 1e3, 3) if mt["conc_latency_avg_list"] else None,
                insert_s=mt["insert_duration"], optimize_s=mt["optimize_duration"], load_s=mt["load_duration"],
                result_file=os.path.join(db, label, st + ".result.json"),
            )
        passes.append(row)
    for ph in ("baseline", "after_load", "after_search", "after_optimisations"):
        p = os.path.join(d, f"footprint_{ph}.json")
        if not os.path.exists(p):
            continue
        try:
            nat = json.load(open(p)).get("native", {})
        except Exception:
            continue
        fps.append({"db": db, "phase": ph, **{k: (json.dumps(v) if isinstance(v, (dict, list)) else v) for k, v in nat.items()}})

cols = ["db", "setting", "filter", "rate_pct", "match_pct", "rep", "step", "status", "collection", "recall", "ndcg", "qps",
        "serial_p99_ms", "serial_p95_ms", "conc_p99_ms", "conc_p95_ms", "conc_avg_ms", "insert_s", "optimize_s", "load_s",
        "result_file"]
with open(os.path.join(run, "passes.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, cols, extrasaction="ignore"); w.writeheader(); w.writerows(passes)
fcols = sorted({k for r in fps for k in r} - {"db", "phase"})
with open(os.path.join(run, "footprint.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, ["db", "phase", *fcols]); w.writeheader(); w.writerows(fps)

agg = defaultdict(list)
for r in passes:
    if r.get("rep") not in (None, "load") and "recall" in r and r["status"] == "ok":
        agg[(r["db"], r["setting"], r["filter"], r["match_pct"])].append(r)
lines = ["| db | setting | filter | match % | passes | recall | QPS | serial p99 ms | conc p99 ms |", "|---|---|---|---|---|---|---|---|---|"]
for (db, s, f, mp), rs in sorted(agg.items(), key=lambda kv: (kv[0][0], kv[0][1], kv[0][2], kv[0][3])):
    n = len(rs); mean = lambda k: sum(x[k] for x in rs) / n  # noqa: E731
    lines.append(f"| {db} | {s} | {f} | {mp} | {n} | {mean('recall'):.4f} | {mean('qps'):.1f} | {mean('serial_p99_ms'):.2f} | "
                 f"{mean('conc_p99_ms'):.2f} |")
bad = [r["step"] + "@" + r["db"] for r in passes if r["status"] != "ok"]
lines += ["", f"steps not ok: {', '.join(bad) if bad else 'none'}"]
open(os.path.join(run, "summary.md"), "w").write("\n".join(lines) + "\n")
print(f"collect: {len(passes)} steps, {len(fps)} footprints, not ok: {len(bad)}")
