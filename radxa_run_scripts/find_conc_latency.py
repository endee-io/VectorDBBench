#!/usr/bin/env python3
"""
Finds the 16-client (concurrent) latencies for searches you already have in a table, by looking them up in
VectorDBBench's result files (the JSON files it writes for every run).

Give the QPS values of your table in the same order as its rows; optionally also the serial p99 values, which
are used to confirm each match. It prints one row per search, tab-separated, ready to paste into the sheet next
to your table:

  Run | QPS | Serial p99 (s) | Avg latency, 16 clients (s) | p95, 16 clients (s) | p99, 16 clients (s) | result file

  python find_conc_latency.py --qps 18.6672 66.2199 93.1075 68.9106 83.1009
  python find_conc_latency.py --qps 18.6672 66.2199 93.1075 68.9106 83.1009 --p99 0.6181 0.586 0.5165 0.5297 0.5441
  python find_conc_latency.py --label 8M_k30_run1          every search whose task label starts with this
  python find_conc_latency.py --results-dir /path/to/results ...    (default: VectorDBBench's results folder)

Values are matched to 4 decimals, as VectorDBBench and the Excel summaries show them.
"""
import argparse
import glob
import json
import os
import sys


def default_results_dir():
    try:
        from vectordb_bench import config
        return str(config.RESULTS_LOCAL_DIR)
    except Exception:  # noqa: BLE001
        return os.path.expanduser("~/VectorDBBench/vectordb_bench/results")


def first(value):
    if isinstance(value, list):
        return value[0] if value else None
    return value


def load_searches(results_dir):
    """Every search result in the folder: dicts with label, file, mtime and the metrics."""
    found = []
    for path in glob.glob(os.path.join(results_dir, "**", "*.json"), recursive=True):
        try:
            with open(path) as f:
                data = json.load(f)
        except Exception:  # noqa: BLE001
            continue
        for result in data.get("results", []) if isinstance(data, dict) else []:
            m = result.get("metrics") or {}
            if m.get("qps") in (None, 0) and not m.get("conc_latency_p99_list"):
                continue   # load-only results have no search metrics
            found.append({
                "label": data.get("task_label") or result.get("task_label") or "",
                "file": os.path.relpath(path, results_dir),
                "mtime": os.path.getmtime(path),
                "qps": m.get("qps"),
                "serial_p99": m.get("serial_latency_p99"),
                "conc_avg": first(m.get("conc_latency_avg_list")),
                "conc_p95": first(m.get("conc_latency_p95_list")),
                "conc_p99": first(m.get("conc_latency_p99_list")),
                "concurrency": first(m.get("conc_num_list")),
            })
    return found


def same(a, b):
    return a is not None and b is not None and round(float(a), 4) == round(float(b), 4)


def fmt(v):
    return "" if v is None else f"{float(v):.4f}"


def main():
    p = argparse.ArgumentParser(description="16-client latencies for searches in a results table (see the top of "
                                            "this file).")
    p.add_argument("--qps", nargs="+", type=float, help="QPS values of the table, in row order")
    p.add_argument("--p99", nargs="+", type=float, help="serial p99 values of the same rows (optional, confirms matches)")
    p.add_argument("--label", help="instead of --qps: every search whose task label starts with this")
    p.add_argument("--results-dir", default=default_results_dir(), help="VectorDBBench results folder")
    args = p.parse_args()
    if not args.qps and not args.label:
        sys.exit("Give --qps values (in table order) or --label")
    if args.p99 and args.qps and len(args.p99) != len(args.qps):
        sys.exit("--p99 needs one value per --qps value")

    searches = load_searches(args.results_dir)
    print(f"# {len(searches)} search results found in {args.results_dir}", file=sys.stderr)
    header = ["Run", "QPS", "Serial p99 (s)", "Avg latency, 16 clients (s)", "p95, 16 clients (s)",
              "p99, 16 clients (s)", "Result file"]
    print("\t".join(header))

    if args.label:
        rows = sorted((s for s in searches if s["label"].startswith(args.label)), key=lambda s: (s["label"], s["mtime"]))
        if not rows:
            sys.exit(f"No search results with a task label starting with {args.label!r}")
        for i, s in enumerate(rows, start=1):
            print("\t".join([str(i), fmt(s["qps"]), fmt(s["serial_p99"]), fmt(s["conc_avg"]), fmt(s["conc_p95"]),
                             fmt(s["conc_p99"]), s["file"]]))
        return

    problems = 0
    for i, q in enumerate(args.qps, start=1):
        matches = [s for s in searches if same(s["qps"], q)]
        if args.p99:
            confirmed = [s for s in matches if same(s["serial_p99"], args.p99[i - 1])]
            matches = confirmed or matches
        if not matches:
            print("\t".join([str(i), fmt(q), fmt(args.p99[i - 1]) if args.p99 else "", "NOT FOUND", "", "", ""]))
            problems += 1
            continue
        s = max(matches, key=lambda x: x["mtime"])
        note = s["file"] + (f"  ({len(matches)} matches, newest used)" if len(matches) > 1 else "")
        if s["concurrency"] not in (None, 16):
            note += f"  [concurrency {s['concurrency']}, not 16]"
        print("\t".join([str(i), fmt(s["qps"]), fmt(s["serial_p99"]), fmt(s["conc_avg"]), fmt(s["conc_p95"]),
                         fmt(s["conc_p99"]), note]))
    if problems:
        print(f"# {problems} value(s) not found: check the numbers, or point --results-dir at the folder with the "
              "result files", file=sys.stderr)


if __name__ == "__main__":
    main()