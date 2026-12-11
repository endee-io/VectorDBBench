#!/usr/bin/env python3
"""
Adds the 16-client (concurrent) latencies to every run table in a results workbook, by looking each search up
in VectorDBBench's result files (the same matching as find_conc_latency.py: QPS + serial p99, 4 decimals).

A run table is a block whose header row starts with "Run Count" and has QPS in its 4th column and serial p99 in
its 5th (Run Count | Recall | nDCG | QPS | p99 | p95). For every table the script writes three columns:

    Concurrent_latency_average | Concurrent_latency_p99 | Concurrent_latency_p95   (16 clients, seconds)

  - right after the table's serial p95 column, when those 3 columns are empty on the table's rows;
  - otherwise directly under the table (Run Count + the 3 columns), when there is room;
  - and always on a new sheet "16-client latency", one block per table, so nothing is lost when a table
    has no room next to it or under it.

The input workbook is not changed: the result goes to <name>_16client.xlsx next to it.

  python add_conc_latency.py It1_radxa.xlsx
  python add_conc_latency.py It1_radxa.xlsx --results-dir ~/VectorDBBench/vectordb_bench/results
"""
import argparse
import copy
import glob
import json
import os
import sys

import openpyxl
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter as L

HEADERS = ["Concurrent_latency_average", "Concurrent_latency_p99", "Concurrent_latency_p95"]
KEYS = ("avg", "p99", "p95")   # same order as HEADERS (p99 before p95, as in the serial columns)
HEADER_FILL, BAND_FILL = "3D6B52", "F3F5F7"   # the run tables' green header and grey band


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
            if m.get("qps") in (None, 0) and not m.get("conc_latency_p99_list"):
                continue
            found.append({"label": data.get("task_label") or res.get("task_label") or "",
                          "file": os.path.relpath(path, results_dir), "mtime": os.path.getmtime(path),
                          "qps": m.get("qps"), "serial_p99": m.get("serial_latency_p99"),
                          "avg": first(m.get("conc_latency_avg_list")), "p95": first(m.get("conc_latency_p95_list")),
                          "p99": first(m.get("conc_latency_p99_list")), "conc": first(m.get("conc_num_list"))})
    return found


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def same(a, b):
    return a is not None and b is not None and round(float(a), 4) == round(float(b), 4)


def lookup(searches, qps, p99):
    matches = [s for s in searches if same(s["qps"], qps)]
    confirmed = [s for s in matches if same(s["serial_p99"], p99)]
    pool = confirmed or matches
    if not pool:
        return None, "NOT FOUND"
    s = max(pool, key=lambda x: x["mtime"])
    note = s["file"]
    if not confirmed:
        note += "  (QPS matched, serial p99 did not)"
    if len(pool) > 1:
        note += f"  ({len(pool)} matches, newest used)"
    if s["conc"] not in (None, 16):
        note += f"  [concurrency {s['conc']}, not 16]"
    return s, note


def merged_lookup(ws):
    cells = set()
    for m in ws.merged_cells.ranges:
        for r in range(m.min_row, m.max_row + 1):
            for c in range(m.min_col, m.max_col + 1):
                cells.add((r, c))
    return cells


def busy(ws, vals, merged, r, c):
    return vals.cell(r, c).value is not None or (r, c) in merged


def block_title(ws, vals, r0, c0):
    """Nearest merged title above the table that covers its first column."""
    best = None
    for m in ws.merged_cells.ranges:
        if m.max_row < r0 and m.min_col <= c0 <= m.max_col and vals.cell(m.min_row, m.min_col).value:
            if best is None or m.min_row > best.min_row:
                best = m
    return str(vals.cell(best.min_row, best.min_col).value).strip() if best else ""


def style_like(dst, src, fmt=None):
    if src.has_style:
        dst.font = copy.copy(src.font)
        dst.border = copy.copy(src.border)
        dst.fill = copy.copy(src.fill)
        dst.alignment = copy.copy(src.alignment)
    dst.number_format = fmt or src.number_format


def write_block(ws, top, c0, rows, hdr_src, dat_src):
    """Run Count + 3 latency columns, with the run tables' look: green header, white/grey bands, 4 decimals."""
    hdr_font = Font(name=hdr_src.font.name or "Arial", size=hdr_src.font.sz or 11, bold=True, color="FFFFFF")
    for j, h in enumerate(["Run Count"] + HEADERS):
        c = ws.cell(top, c0 + j, h)
        c.font, c.fill = hdr_font, PatternFill("solid", fgColor=HEADER_FILL)
        c.alignment = Alignment(horizontal="left", vertical="center")
    dat_font = copy.copy(dat_src.font)
    for i, (run, _, _, s, _) in enumerate(rows, start=1):
        fill = PatternFill("solid", fgColor="FFFFFF" if i % 2 else BAND_FILL)
        vals = [run] + [round(s[k], 4) if s and s[k] is not None else None for k in KEYS]
        for j, v in enumerate(vals):
            c = ws.cell(top + i, c0 + j, v)
            c.font, c.fill = copy.copy(dat_font), fill
            c.border = copy.copy(dat_src.border)
            c.alignment = Alignment(horizontal="right")
            c.number_format = "0" if j == 0 else "0.0000"


def main():
    p = argparse.ArgumentParser(description="Add 16-client latencies to every run table (see the top of this file).")
    p.add_argument("workbook")
    p.add_argument("--results-dir", default=default_results_dir())
    p.add_argument("--out", help="output file (default <name>_16client.xlsx)")
    args = p.parse_args()

    out = args.out or os.path.splitext(args.workbook)[0] + "_16client.xlsx"
    wb = openpyxl.load_workbook(args.workbook)                  # written
    wbv = openpyxl.load_workbook(args.workbook, data_only=True)  # values (in case cells hold formulas)
    searches = load_searches(args.results_dir)
    print(f"{len(searches)} search results in {args.results_dir}")
    if not searches:
        sys.exit("No VectorDBBench search results found: point --results-dir at the folder with the JSON files")

    if "16-client latency" in wb.sheetnames:
        del wb["16-client latency"]
    summary = wb.create_sheet("16-client latency")
    sr = 1
    summary.cell(sr, 1, "16-client latencies for every run table (matched by QPS + serial p99 in VectorDBBench's "
                        "result files)").font = Font(bold=True, size=12)
    sr += 2
    missing = 0
    for ws in wb.worksheets:
        if ws.title == "16-client latency":
            continue
        vals = wbv[ws.title]
        merged = merged_lookup(ws)
        tables = [(c.row, c.column) for row in vals.iter_rows() for c in row if c.value == "Run Count"]
        for r0, c0 in tables:
            n = 0
            while num(vals.cell(r0 + n + 1, c0).value) is not None:
                n += 1
            if n == 0:
                continue
            title = block_title(ws, vals, r0, c0)
            where = f"{ws.title}!{L(c0)}{r0}"
            rows = []
            for i in range(1, n + 1):
                qps, p99 = num(vals.cell(r0 + i, c0 + 3).value), num(vals.cell(r0 + i, c0 + 4).value)
                s, note = lookup(searches, qps, p99)
                if s is None:
                    missing += 1
                rows.append((vals.cell(r0 + i, c0).value, qps, p99, s, note))

            # Under the table, in its first 4 columns (Run Count + the 3 latencies), styled like a run table.
            # Nothing is placed beside a table: the next block starts one column after it.
            placed = None
            need = n + 1
            for start in (r0 + n + 2, r0 + n + 1):          # one blank row first; directly under if that is all
                if all(not busy(ws, vals, merged, start + i, c0 + j) for i in range(need) for j in range(4)):
                    write_block(ws, start, c0, rows, ws.cell(r0, c0), ws.cell(r0 + 1, c0 + 5))
                    placed = f"under the table ({L(c0)}{start}:{L(c0 + 3)}{start + n})"
                    break
            if not placed:
                note_row = r0 + n + 1
                if not busy(ws, vals, merged, note_row, c0):
                    c = ws.cell(note_row, c0, "16-client latencies for this table: sheet '16-client latency'")
                    c.font = Font(name=ws.cell(r0 + 1, c0).font.name, italic=True, color="666666")
                placed = "only on the '16-client latency' sheet (no room under the table)"

            # 3. always: the summary sheet
            summary.cell(sr, 1, f"{title or '(no title)'}  [{where}]").font = Font(bold=True)
            summary.cell(sr, 8, placed).font = Font(italic=True, color="555555")
            sr += 1
            for j, h in enumerate(["Run", "QPS", "Serial p99 (s)"] + HEADERS + ["Result file"], start=1):
                c = summary.cell(sr, j, h)
                c.font = Font(bold=True, color="FFFFFF")
                c.fill = PatternFill("solid", fgColor="1F3864")
                c.alignment = Alignment(wrap_text=True, vertical="center")
            sr += 1
            for run, qps, p99, s, note in rows:
                vals_out = [run, qps, p99] + [round(s[k], 4) if s and s[k] is not None else None for k in KEYS]
                for j, v in enumerate(vals_out, start=1):
                    c = summary.cell(sr, j, v)
                    if j >= 2:
                        c.number_format = "0.0000"
                summary.cell(sr, 7, note if s else "NOT FOUND in the result files")
                sr += 1
            sr += 1
            print(f"{where:12s} {title[:60]:60s} -> {placed}" + (f"  [{sum(1 for r in rows if r[3] is None)} not found]"
                                                                 if any(r[3] is None for r in rows) else ""))
    widths = [8, 11, 13, 16, 16, 16, 70, 40]
    for i, w in enumerate(widths, start=1):
        summary.column_dimensions[L(i)].width = w
    wb.save(out)
    print(f"\nSaved {out}")
    if missing:
        print(f"{missing} search(es) not found in the result files: see 'NOT FOUND' on the '16-client latency' sheet")


if __name__ == "__main__":
    main()