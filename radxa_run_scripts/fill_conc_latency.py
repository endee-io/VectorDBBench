#!/usr/bin/env python3
"""
Fills the empty concurrent-latency cells of the report's 'All runs' table from VectorDBBench's result files.

For every row of 'All runs' it takes the QPS and the serial p99, finds the search with the same values in the
result JSON files (QPS and serial p99 to 4 decimals, as VectorDBBench writes them), and writes that search's
16-client latencies into the empty 'Concurrent avg / p99 / p95 (ms)' cells. Cells that already hold a value are
left alone (a different value in the result file is reported, not written).

Works on the report workbook (.xlsx, sheet 'All runs') or on a CSV export of that sheet. The input is not
changed: the result goes to <name>_conc.xlsx / <name>_conc.csv next to it.

  python fill_conc_latency.py "Radxa NX5 vector DB benchmark v2.xlsx"
  python fill_conc_latency.py all_runs.csv
  python fill_conc_latency.py report.xlsx --results-dir ~/VectorDBBench/vectordb_bench/results
"""
import argparse
import csv
import glob
import json
import os
import sys

COLS = {"qps": "QPS (16 clients)", "sp99": "Serial p99 (ms)", "avg": "Concurrent avg (ms)",
        "p99": "Concurrent p99 (ms)", "p95": "Concurrent p95 (ms)", "cfg": "Configuration", "db": "Database",
        "size": "Size", "n": "Search #"}


def default_results_dir():
    try:
        from vectordb_bench import config
        return str(config.RESULTS_LOCAL_DIR)
    except Exception:  # noqa: BLE001
        return os.path.expanduser("~/VectorDBBench/vectordb_bench/results")


def first(v):
    return (v[0] if v else None) if isinstance(v, list) else v


def load_searches(results_dir):
    found = []
    for path in glob.glob(os.path.join(results_dir, "**", "*.json"), recursive=True):
        try:
            with open(path) as f:
                data = json.load(f)
        except Exception:  # noqa: BLE001
            continue
        for res in data.get("results", []) if isinstance(data, dict) else []:
            m = res.get("metrics") or {}
            if not m.get("qps") or not m.get("conc_latency_p99_list"):
                continue
            found.append({"file": os.path.relpath(path, results_dir), "mtime": os.path.getmtime(path),
                          "qps": m.get("qps"), "sp99": m.get("serial_latency_p99"),
                          "avg": first(m.get("conc_latency_avg_list")), "p99": first(m.get("conc_latency_p99_list")),
                          "p95": first(m.get("conc_latency_p95_list")), "conc": first(m.get("conc_num_list"))})
    return found


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def same(a, b):
    return a is not None and b is not None and round(float(a), 4) == round(float(b), 4)


def lookup(searches, qps, sp99_s):
    matches = [s for s in searches if same(s["qps"], qps)]
    confirmed = [s for s in matches if same(s["sp99"], sp99_s)]
    pool = confirmed or matches
    if not pool:
        return None, "NOT FOUND"
    s = max(pool, key=lambda x: x["mtime"])
    note = s["file"] + ("" if confirmed else "  (QPS matched, serial p99 did not)")
    if len(pool) > 1:
        note += f"  ({len(pool)} matches, newest used)"
    if s["conc"] not in (None, 16):
        note += f"  [concurrency {s['conc']}, not 16]"
    return s, note


def process(rows, get, put, label):
    """rows: iterable of row ids; get(row, key) -> value; put(row, key, value). Returns counts."""
    filled = skipped = missing = conflicts = 0
    for row in rows:
        qps, sp99_ms = num(get(row, "qps")), num(get(row, "sp99"))
        if qps is None:
            continue
        empty = [k for k in ("avg", "p99", "p95") if num(get(row, k)) is None]
        s, note = lookup(SEARCHES, qps, None if sp99_ms is None else sp99_ms / 1000)
        name = f"{get(row, 'db')} {get(row, 'size')} | {str(get(row, 'cfg'))[:55]} | search {get(row, 'n')}"
        if s is None:
            if empty:
                missing += 1
                print(f"NOT FOUND   {name}  (QPS {qps}, serial p99 {sp99_ms} ms)")
            continue
        for k in ("avg", "p99", "p95"):
            new = round(s[k] * 1000, 2) if s[k] is not None else None
            old = num(get(row, k))
            if old is None and new is not None:
                put(row, k, new)
            elif old is not None and new is not None and abs(old - new) > 0.051:
                conflicts += 1
                print(f"DIFFERENT   {name}: {COLS[k]} sheet {old} vs result file {new} (kept the sheet value)")
        if empty:
            filled += 1
            print(f"filled      {name}  <- {note}")
        else:
            skipped += 1
    print(f"\n{label}: {filled} searches filled, {skipped} already complete, {missing} not found, {conflicts} differing values")


def main():
    global SEARCHES
    p = argparse.ArgumentParser(description="Fill concurrent latencies in 'All runs' (see the top of this file).")
    p.add_argument("file", help="report .xlsx (sheet 'All runs') or a CSV export of that sheet")
    p.add_argument("--results-dir", default=default_results_dir())
    p.add_argument("--sheet", default="All runs")
    args = p.parse_args()
    SEARCHES = load_searches(args.results_dir)
    print(f"{len(SEARCHES)} search results with concurrent latencies in {args.results_dir}\n")
    if not SEARCHES:
        sys.exit("No result files found: point --results-dir at VectorDBBench's results folder")
    base, ext = os.path.splitext(args.file)

    if ext.lower() == ".csv":
        with open(args.file, newline="") as f:
            data = list(csv.reader(f))
        hrow = next(i for i, r in enumerate(data) if COLS["qps"] in r)
        idx = {k: data[hrow].index(v) for k, v in COLS.items() if v in data[hrow]}
        for r in data:
            r.extend([""] * (len(data[hrow]) - len(r)))

        def get(i, k):
            return data[i][idx[k]] if k in idx else None

        def put(i, k, v):
            data[i][idx[k]] = v
        process(range(hrow + 1, len(data)), get, put, args.file)
        out = base + "_conc.csv"
        with open(out, "w", newline="") as f:
            csv.writer(f).writerows(data)
    else:
        import openpyxl
        wb = openpyxl.load_workbook(args.file)
        ws = wb[args.sheet]
        hrow = next(r for r in range(1, 30) if any(ws.cell(r, c).value == COLS["qps"] for c in range(1, ws.max_column + 1)))
        idx = {k: c for c in range(1, ws.max_column + 1) for k, v in COLS.items() if ws.cell(hrow, c).value == v}

        def get(r, k):
            return ws.cell(r, idx[k]).value if k in idx else None

        def put(r, k, v):
            ws.cell(r, idx[k]).value = v
        process(range(hrow + 1, ws.max_row + 1), get, put, f"{args.file} [{args.sheet}]")
        out = base + "_conc.xlsx"
        wb.save(out)
    print(f"Saved {out}")


if __name__ == "__main__":
    main()