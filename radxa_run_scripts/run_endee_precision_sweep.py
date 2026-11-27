#!/usr/bin/env python3
"""
Runs the Endee benchmark for several precisions one after another, unattended, smallest first:

  for each precision (default: int8, int8e, int16, float16, float32):
    1. benchmark: load the collection and run 5 searches
       (run_benchmark_with_ram_and_temp_with_sudo_reboot.py --size <size> --precision <p>)
    2. restart the server: docker compose down (Endee), sudo reboot, stop Qdrant / Vespa / Redis / Milvus if they
       started by themselves, docker compose up -d (Endee), wait until Endee answers
    3. RAM measurement: measure_collection_ram.py <collection>  (loads the collection with an object fetch, no
       search: "after reboot + object fetch")
    4. write the results into one Excel workbook: an Overview sheet comparing the precisions, an "All precisions"
       sheet with every precision's block one below the other, and one sheet per precision; each block is the
       benchmark's Run Count table (Recall, nDCG, QPS, p99, p95 for every search) with the summary table below it
    5. delete the collection in Endee, then empty Endee's deleted-collections folder (ENDEE_DELETED_DIR,
       ~/data/deleted): Endee's delete only moves the collection there, so this is what frees the disk space

  export ENDEE_TOKEN="..."
  python run_endee_precision_sweep.py                              1M, all five precisions
  python run_endee_precision_sweep.py --precisions int8 float32
  python run_endee_precision_sweep.py --keep-data                  keep the collections (no delete)
  python run_endee_precision_sweep.py --check                      only the benchmark script's --check per precision

The workbook is rewritten after every precision, so finished precisions are kept if a later one fails. If a step
fails, the precision is marked FAILED in the workbook and the sweep goes on with the next one (its collection is
still deleted); --stop-on-error stops instead.

Needs, in the same folder: run_benchmark_with_ram_and_temp_with_sudo_reboot.py, measure_collection_ram.py and the
copy it imports (run_benchmark_with_ram_and_temp.py, identical to the first); passwordless `sudo reboot` on the
server; ENDEE_TOKEN exported; openpyxl in the venv. Run it inside tmux.
"""
import argparse
import csv
import glob
import os
import statistics
import subprocess
import sys
import time
from copy import copy
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run_benchmark_with_ram_and_temp_with_sudo_reboot as eb  # noqa: E402

BENCH_SCRIPT = os.path.join(HERE, "run_benchmark_with_ram_and_temp_with_sudo_reboot.py")
RAM_SCRIPT = os.path.join(HERE, "measure_collection_ram.py")
RAM_CSV = os.path.join(HERE, "collection_ram_results.csv")
# measure_collection_ram.py starts a new, timestamped CSV when its columns change; read all of them
RAM_CSV_GLOB = os.path.join(HERE, "collection_ram_results*.csv")
DEFAULT_PRECISIONS = ["int8", "int8e", "int16", "float16", "float32"]   # smallest first
# Endee's delete only moves a collection into this folder; the space is freed when its contents are removed
ENDEE_DELETED_DIR = "/home/radxa/data/deleted"
SWEEP_DIR = os.path.join(HERE, "endee_sweeps")


# ============================================================
# HELPERS
# ============================================================
def read_csv(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def num(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def settings_for(precision, size):
    """Collection name and a fresh task label for this precision, the same way the benchmark script makes them."""
    eb.apply_settings(eb.parse_args(["--size", size, "--precision", precision]))
    return eb.COLLECTION_NAME, eb.TASK_LABEL


def delete_collection(name):
    """Deletes the collection through Endee's API; returns (deleted, note)."""
    import requests
    from endee import endee
    nd = endee.Endee(token=eb.TOKEN)
    nd.set_base_url(eb.BASE_URL)
    resp = requests.delete(f"{nd.base_url}/collection/{name}", headers={"Authorization": nd.token}, timeout=300)
    eb.COLLECTION_NAME = name
    exists, _, note, _ = eb.collection_status()
    if exists is False:
        return True, f"HTTP {resp.status_code}"
    return False, f"HTTP {resp.status_code} {resp.text[:200]}; collection status: {note}"


def empty_deleted_dir():
    """Removes the contents of Endee's deleted-collections folder on the server (the folder itself stays).
    Tries as radxa first, then with passwordless sudo; returns a short report."""
    d = ENDEE_DELETED_DIR
    script = (f"D={d}\n"
              "[ -d \"$D\" ] || { echo \"NOFOLDER $D\"; exit 0; }\n"
              "echo \"BEFORE $(du -sh \"$D\" 2>/dev/null | cut -f1)\"\n"
              "if ! rm -rf \"$D\"/* \"$D\"/.[!.]* 2>/dev/null; then sudo -n rm -rf \"$D\"/* \"$D\"/.[!.]* 2>/dev/null "
              "|| echo FAILED; fi\n"
              "echo \"AFTER $(du -sh \"$D\" 2>/dev/null | cut -f1) $(ls -A \"$D\" 2>/dev/null | wc -l)\"\n")
    out = eb.run_on_server(script, timeout=600)
    if "NOFOLDER" in out:
        return False, f"{d} does not exist (set ENDEE_DELETED_DIR)"
    words = dict(line.split(" ", 1) for line in out.strip().splitlines() if " " in line)
    left = (words.get("AFTER", "? ?").split() + ["?"])[1]
    if "FAILED" in out or left not in ("0",):
        return False, (f"{d} not fully emptied ({left} entries left; files may belong to root). Empty it by hand: "
                       f"sudo rm -rf {d}/*")
    return True, f"{d} emptied ({words.get('BEFORE', '?')} -> {words.get('AFTER', '?').split()[0]})"


def run_logged(cmd):
    eb.log("   $ " + " ".join(os.path.basename(c) if c.endswith(".py") else c for c in cmd))
    return subprocess.run(cmd).returncode


def run_on_server_safe(command):
    try:
        return eb.run_on_server(command + "\n").strip()
    except Exception as e:  # noqa: BLE001
        return f"(could not run '{command}': {e})"


# ============================================================
# EXCEL
# ============================================================
SUMMARY_FIELDS = [
    ("Load Duration (s)", ("bench", "load_duration_s"), "insert + optimize, from the benchmark run"),
    ("NUM_PARALLEL_INSERTS", ("bench", "num_parallel_inserts"), None),
    ("Precision", ("ram", "precision"), "read from the collection"),
    ("Elements", ("ram", "elements"), None),
    ("Data Dir Size", ("bench", "data_dir_size"), "du -sh of the collection's folder"),
    ("Data Dir Size (GiB)", ("bench", "data_dir_gib"), None),
    ("Disk (Endee API, GiB)", ("ram", "disk_gib"), None),
    ("Graph (GiB)", ("ram", "graph_gib"), "Endee API"),
    ("Vector cache (GiB)", ("ram", "vector_cache_gib"), "Endee API"),
    ("Collection RAM (GiB)", ("ram", "endee_ram_gib"), "graph + vector cache"),
    ("Process RES (GiB)", ("ram", "endee_process_res_gib"), "htop RES of ndd-neon"),
    ("Process private (GiB)", ("ram", "endee_process_private_gib"), "RES - SHR"),
    ("Process shared / MDBX (GiB)", ("ram", "endee_process_shared_mdbx_gib"), "htop SHR (MDBX pages)"),
    ("Process swap (GiB)", ("ram", "endee_process_swap_gib"), "VmSwap, not counted in RES"),
    ("Process private + swap (GiB)", ("ram", "endee_process_private_plus_swap_gib"), "memory that cannot be dropped"),
    ("Board used (GiB)", ("ram", "board_used_free_gib"), "free's used (total - available)"),
    ("Board buff/cache (GiB)", ("ram", "machine_buff_cache_gib"), None),
    ("Board available (GiB)", ("ram", "board_available_gib"), None),
    ("Board swap used (GiB)", ("ram", "board_swap_used_gib"), "zram"),
    ("Load from disk (object fetch, s)", ("ram", "load_from_disk_s"), "time to load the collection after the reboot"),
    ("Reboot until Endee answers (s)", ("meta", "restart_s"), "compose down, sudo reboot, compose up -d"),
    ("RAM measured", ("ram", "measured"), None),
]
TEXT_KEYS = ("precision", "data_dir_size", "measured")


def write_workbook(path, title, results):
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Font, PatternFill

    font, bold = Font(name="Arial", size=11), Font(name="Arial", size=11, bold=True)
    head_font = Font(name="Arial", size=11, bold=True, color="FFFFFF")
    head_fill = PatternFill("solid", start_color="3D6B52")
    stripe = PatternFill("solid", start_color="F3F5F7")
    left = Alignment(horizontal="left")

    def header(ws, row, names):
        for col, name in enumerate(names, start=1):
            c = ws.cell(row, col, name)
            c.font, c.fill = head_font, head_fill

    wb = Workbook()
    ov = wb.active
    ov.title = "Overview"
    ov.cell(1, 1, title).font = Font(name="Arial", size=13, bold=True)
    cols = ["Precision", "Outcome", "Load Duration (s)", "Recall (median)", "QPS (median of searches 2-5)",
            "Serial p99 (s, median)", "Collection RAM (GiB)", "Process private + swap (GiB)",
            "Process RES (GiB)", "Data Dir (GiB)", "Benchmark label"]
    header(ov, 3, cols)
    for i, r in enumerate(results, start=4):
        runs = r["runs"]
        qps = [x["qps"] for x in runs if x["qps"] is not None]
        later = qps[1:] if len(qps) > 1 else qps
        recall = [x["recall"] for x in runs if x["recall"] is not None]
        p99 = [x["p99"] for x in runs if x["p99"] is not None]
        ram, bench = r["ram"] or {}, r["bench"] or {}
        values = [r["precision"], r["outcome"], num(bench.get("load_duration_s")),
                  statistics.median(recall) if recall else None, statistics.median(later) if later else None,
                  statistics.median(p99) if p99 else None, num(ram.get("endee_ram_gib")),
                  num(ram.get("endee_process_private_plus_swap_gib")), num(ram.get("endee_process_res_gib")),
                  num(bench.get("data_dir_gib")), r["label"]]
        for col, value in enumerate(values, start=1):
            c = ov.cell(i, col, value)
            c.font = font
            if i % 2:
                c.fill = stripe
    for col in range(1, len(cols) + 1):
        ov.column_dimensions[ov.cell(3, col).column_letter].width = 22
    ov.column_dimensions["K"].width = 30

    for r in results:
        ws = wb.create_sheet(r["precision"][:31])
        ws.cell(1, 1, f"Endee {r['collection']} ({r['size']}, precision {r['precision']}) | HNSW M={eb.M}, "
                      f"ef_con={eb.EF_CON}, ef_search={eb.EF_SEARCH}, k={eb.DEFAULT_K}, concurrency={eb.CONCURRENCY}"
                      f" | {r['label']} | {r['outcome']}").font = Font(name="Arial", size=13, bold=True)
        row = 3
        ws.cell(row, 1, "Benchmark run (load + searches)").font = bold
        row += 1
        header(ws, row, ["Run Count", "Recall", "nDCG", "QPS", "Latency (p99) in s", "Latency (p95) in s"])
        row += 1
        for n, x in enumerate(r["runs"]):
            for col, value in enumerate([x["run"], x["recall"], x["ndcg"], x["qps"], x["p99"], x["p95"]], start=1):
                c = ws.cell(row, col, value)
                c.font = font
                if n % 2:
                    c.fill = stripe
            row += 1
        if not r["runs"]:
            ws.cell(row, 1, "no search results (see the outcome above)").font = font
            row += 1
        row += 2
        ws.cell(row, 1, "Summary (RAM after reboot + object fetch, before any search)").font = bold
        row += 1
        header(ws, row, ["Field", "Value", "Note"])
        row += 1
        sources = {"bench": r["bench"] or {}, "ram": r["ram"] or {}, "meta": r["meta"]}
        for label, (src, key), note in SUMMARY_FIELDS:
            value = sources[src].get(key)
            if key not in TEXT_KEYS and num(value) is not None:
                value = num(value)
            ws.cell(row, 1, label).font = bold
            c = ws.cell(row, 2, "" if value in (None, "") else value)
            c.font, c.alignment = font, left
            if note:
                ws.cell(row, 3, note).font = font
            row += 1
        ws.column_dimensions["A"].width = 38
        for letter in "BDEF":
            ws.column_dimensions[letter].width = 20
        ws.column_dimensions["C"].width = 44

    # everything on one sheet too: each precision's block one below the other
    stacked = wb.create_sheet("All precisions", 1)
    row = 1
    for ws in [w for w in wb.worksheets if w.title not in ("Overview", "All precisions")]:
        for src_row in ws.iter_rows():
            for cell in src_row:
                if cell.value is None:
                    continue
                dst = stacked.cell(row + cell.row - 1, cell.column, cell.value)
                if cell.has_style:
                    dst.font, dst.fill, dst.alignment = copy(cell.font), copy(cell.fill), copy(cell.alignment)
        row += ws.max_row + 3
    for letter, width in (("A", 38), ("B", 20), ("C", 44), ("D", 20), ("E", 20), ("F", 20)):
        stacked.column_dimensions[letter].width = width

    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp.xlsx"
    wb.save(tmp)
    os.replace(tmp, path)


# ============================================================
# ONE PRECISION
# ============================================================
def run_precision(precision, size, keep_data, results, path, title):
    collection, label = settings_for(precision, size)
    r = {"precision": precision, "size": size, "collection": collection, "label": label, "outcome": "running",
         "runs": [], "bench": None, "ram": None, "meta": {"restart_s": None}}
    results.append(r)
    eb.log("=" * 70)
    eb.log(f"[{precision}] collection {collection}, benchmark label {label}")

    def fail(step, detail=""):
        r["outcome"] = f"FAILED at {step}" + (f": {detail}" if detail else "")
        eb.log(f"[{precision}] [ERROR] {r['outcome']}")

    try:
        checkpoint = os.path.join(os.getcwd(), f"insert_checkpoint_{collection}.json")
        if os.path.exists(checkpoint):
            os.remove(checkpoint)
            eb.log(f"[{precision}] removed a leftover insert checkpoint: {checkpoint}")

        eb.log(f"[{precision}] 1/4 benchmark: load + searches")
        code = run_logged([sys.executable, "-u", BENCH_SCRIPT, "--size", size, "--precision", precision,
                           "--label", label])
        rows = [x for x in read_csv(eb.OUTPUT_CSV) if x.get("task_label") == label]
        r["bench"] = rows[0] if rows else None
        r["runs"] = [{"run": int(num(x.get("search_overall")) or i + 1), "recall": num(x.get("recall")),
                      "ndcg": num(x.get("ndcg")), "qps": num(x.get("qps")),
                      "p99": num(x.get("serial_latency_p99")), "p95": num(x.get("serial_latency_p95"))}
                     for i, x in enumerate(rows)]
        write_workbook(path, title, results)
        if code != 0 or not rows:
            fail("benchmark", f"exit code {code}, {len(rows)} search rows")
            return

        eb.log(f"[{precision}] 2/4 reboot: compose down, sudo reboot, compose up -d, wait until Endee answers")
        eb.COLLECTION_NAME = collection
        r["meta"]["restart_s"] = eb.restart_server()

        eb.log(f"[{precision}] 3/4 RAM measurement (object fetch loads the collection, no search)")
        started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        code = run_logged([sys.executable, "-u", RAM_SCRIPT, collection])
        ram_rows = sorted((x for f in glob.glob(RAM_CSV_GLOB) for x in read_csv(f)
                           if x.get("collection") == collection and x.get("measured_at", "") >= started),
                          key=lambda x: x.get("measured_at", ""))
        r["ram"] = ram_rows[-1] if ram_rows else None
        if code != 0 or not ram_rows:
            fail("RAM measurement", f"exit code {code}")
        else:
            r["ram"] = {**r["ram"], "measured": "after reboot + compose up + object fetch (no search)"}
            r["outcome"] = "OK"
    except SystemExit as e:              # the benchmark module's fatal() exits; record it and go on
        fail("restart", str(e))
    except Exception as e:  # noqa: BLE001
        fail("unexpected error", str(e))
    finally:
        write_workbook(path, title, results)
        if keep_data:
            eb.log(f"[{precision}] 4/4 keeping collection {collection} (--keep-data)")
        else:
            eb.log(f"[{precision}] 4/4 deleting collection {collection} to free its data folder")
            try:
                deleted, note = delete_collection(collection)
                eb.log(f"[{precision}]    " + ("deleted in Endee" if deleted else f"[WARN] NOT deleted ({note}); "
                                              "delete it in Endee's web UI (Collections) to free the space"))
                if deleted:
                    emptied, report = empty_deleted_dir()
                    eb.log(f"[{precision}]    " + (report if emptied else f"[WARN] {report}"))
                eb.log("   " + run_on_server_safe("df -h / | tail -1"))
            except Exception as e:  # noqa: BLE001
                eb.log(f"[{precision}] [WARN] could not delete {collection}: {e}")
        eb.log(f"[{precision}] done: {r['outcome']} | workbook {path}")


# ============================================================
# MAIN
# ============================================================
def main():
    p = argparse.ArgumentParser(description="Endee benchmark + reboot + RAM measurement for several precisions "
                                            "(see the top of this file).")
    p.add_argument("--size", default="1M", help="collection size (default %(default)s)")
    p.add_argument("--precisions", nargs="+", default=DEFAULT_PRECISIONS, choices=list(eb.PRECISIONS),
                   help="precisions in the order to run (default: %(default)s)")
    p.add_argument("--keep-data", action="store_true", help="do not delete each collection after it is measured")
    p.add_argument("--stop-on-error", action="store_true", help="stop the sweep at the first failed precision")
    p.add_argument("--check", action="store_true", help="only run the benchmark script's --check per precision")
    args = p.parse_args()
    sys.stdout.reconfigure(line_buffering=True)

    if eb.TOKEN.startswith("<"):
        sys.exit("Set the Endee token first: export ENDEE_TOKEN=\"...\"")
    if args.check:
        for prec in args.precisions:
            subprocess.run([sys.executable, "-u", BENCH_SCRIPT, "--size", args.size, "--precision", prec, "--check"])
        return

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    path = os.path.join(SWEEP_DIR, f"endee_{args.size}_precision_sweep_{stamp}.xlsx")
    log_path = os.path.expanduser(os.path.join(eb.LOG_DIR, f"endee_{args.size}_precision_sweep_{stamp}.log"))
    os.makedirs(os.path.dirname(log_path), exist_ok=True)
    eb._LOG_FH = open(log_path, "a", encoding="utf-8")
    title = (f"Endee {args.size} precision sweep ({', '.join(args.precisions)}) | started "
             f"{datetime.now():%Y-%m-%d %H:%M:%S}")
    eb.log(title)
    eb.log(f"Workbook {path} | log {log_path} | collections are "
           + ("kept" if args.keep_data else "deleted after each precision"))

    # after each reboot, before Endee starts: stop databases that start by themselves
    eb.POST_REBOOT_COMMANDS = list(eb.POST_REBOOT_COMMANDS) + [
        "(cd ~/milvus && docker compose down) >/dev/null 2>&1; docker stop qdrant vespa redis >/dev/null 2>&1; "
        "docker ps --format '{{.Names}}'"]

    results = []
    start = time.time()
    for prec in args.precisions:
        run_precision(prec, args.size, args.keep_data, results, path, title)
        if args.stop_on_error and results[-1]["outcome"] != "OK":
            eb.log("--stop-on-error: stopping the sweep")
            break
    eb.log("=" * 70)
    eb.log(f"Sweep finished in {(time.time() - start) / 3600:.1f} h")
    for r in results:
        eb.log(f"   {r['precision']:<10} {r['outcome']}")
    eb.log(f"Workbook: {path}")
    eb.log(f"Log: {log_path}")


if __name__ == "__main__":
    main()