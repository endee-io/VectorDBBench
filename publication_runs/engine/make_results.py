#!/usr/bin/env python3
"""Write runs/<RUN_ID>/RESULTS.md (tables from summary.csv / passes.csv, one section per DB in the run). usage: make_results.py RUN_DIR
Note: interpretation is written by hand afterwards - re-running this overwrites RESULTS.md."""
import csv, os, sys
run = sys.argv[1]
S = list(csv.DictReader(open(os.path.join(run, "summary.csv"))))
P = list(csv.DictReader(open(os.path.join(run, "passes.csv"))))
order = {"float32": 0, "float": 0, "float16": 1, "bfloat16": 2, "int8": 3, "binary": 4}
f = lambda v, n=0: "-" if v in ("", None) else f"{float(v):,.{n}f}"
def table(db):
    rs = sorted((r for r in S if r["db"] == db), key=lambda r: order.get(r["config"], 9))
    if any(r.get("qps_grpc") for r in rs):   # Qdrant: REST (p1-p3) and gRPC (p4-p5) on the same collection
        out = ["| config | collection | recall@30 | QPS REST | QPS gRPC | serial p99 ms REST / gRPC | conc. p99 ms REST / gRPC | load s | RAM MB | disk MB | docs |",
               "|---|---|---|---|---|---|---|---|---|---|---|"]
        for r in rs:
            out.append(f"| `{r['config']}` | `{r['collection']}` | {f(r['recall'],4)} | {f(r['qps'])} | {f(r.get('qps_grpc'))} | "
                       f"{f(r['serial_p99_ms'],1)} / {f(r.get('serial_p99_grpc_ms'),1)} | {f(r['conc_p99_ms'],1)} / {f(r.get('conc_p99_grpc_ms'),1)} | "
                       f"{f(r['load_s'])} | {f(r['ram_mb'])} | {f(r['disk_mb'])} | {int(float(r['docs'])) if r.get('docs') else '-'} |")
        return "\n".join(out)
    out = ["| config | collection | recall@30 | Δ vs float | QPS (c=16) | serial p99 / p95 ms | conc. p99 / p95 ms | load s | RAM MB (× float) | disk MB | docs |",
           "|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in rs:
        out.append(f"| `{r['config']}` | `{r['collection']}` | {f(r['recall'],4)} | {format(float(r['recall_vs_float']), '+.4f') if r.get('recall_vs_float') else '-'} | {f(r['qps'])} | {f(r['serial_p99_ms'],1)} / {f(r['serial_p95_ms'],1)} | "
                   f"{f(r['conc_p99_ms'],1)} / {f(r['conc_p95_ms'],1)} | {f(r['load_s'])} | {f(r['ram_mb'])}{' (' + format(float(r['ram_vs_float']), '.2f') + '×)' if r.get('ram_vs_float') else ''} | {f(r['disk_mb'])} | {format(int(float(r['docs'])), ',') if r.get('docs') else 'same collection as k1'} |")
    return "\n".join(out)
def passes(db):
    rs = sorted((r for r in P if r["db"] == db), key=lambda r: (order.get(r["config"], 9), r["pass"]))
    out = ["| config | pass | recall@30 | QPS | conc. p99 ms | conc. p95 ms |", "|---|---|---|---|---|---|"]
    out += [f"| `{r['config']}` | {r['pass']} | {f(r['recall'],4)} | {f(r['qps'])} | {f(r['conc_p99_ms'],1)} | {f(r['conc_p95_ms'],1)} |" for r in rs]
    return "\n".join(out)
nok = sum(1 for r in P if r["status"] == "ok")
dbs = [d for d in ("redis", "vespa", "qdrant", "milvus") if any(r["db"] == d for r in S)]
spread = max((float(r["recall_spread"]) for r in S if r.get("recall_spread")), default=0.0)
docs = sorted({int(float(r["docs"])) for r in S if r.get("docs")})
md = f"""# 1M results — {", ".join(d.capitalize() for d in dbs)} (`{os.path.basename(run.rstrip('/'))}`)

`{os.environ.get("CASE_TYPE", "Performance768D1M")}`, k / concurrency / HNSW settings as in `environment.txt`. Only the database under test was running.

**{nok} of {len(P)} passes succeeded.** Documents per collection: {", ".join(f"{d:,}" for d in docs) or "-"}.
Each config = p1 load + search, then p2 and p3 search-only on the same collection; the tables show the average of the 3 passes.
Largest recall difference between passes of one config: {spread:.4f}.
"""
for d in dbs:
    md += f"\n## {d.capitalize()}\n{table(d)}\n"
md += "\n## Pass-by-pass (consistency check)\n"
for d in dbs:
    md += f"\n### {d.capitalize()}\n{passes(d)}\n"
md += """
## Read before comparing databases
* The same HNSW parameters are not the same search effort in every engine: compare QPS at *equal recall* (sweep ef per DB), not at equal ef.
* RAM / disk sources differ per DB (see `README.md`, "Where each number comes from").
* Findings / interpretation: add them after reviewing the numbers.
"""
open(os.path.join(run, "RESULTS.md"), "w").write(md)
print("wrote", os.path.join(run, "RESULTS.md"))
