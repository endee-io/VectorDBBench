#!/usr/bin/env python3
"""
Runs the Qdrant benchmark for several datatypes one after another, unattended, smallest datatype first:

  for each datatype (default: turbo4, turbo8, float16, turbo16, float32):
    1. benchmark: load the collection and run 5 searches
       (run_qdrant_benchmark_with_ram_and_temp_with_sudo_reboot.py --size <size> --datatype <dt>)
    2. restart the server: docker stop qdrant, sudo reboot, stop Endee / Milvus / Vespa / Redis if they started by
       themselves, docker start qdrant, wait until Qdrant is ready, the collection is green and its RAM has settled
    3. RAM measurement: measure_qdrant_ram.py <collection>  ("after reboot + start, before any search")
    4. write the results into one Excel workbook: an Overview sheet comparing the datatypes, an "All datatypes"
       sheet with every datatype's block one below the other, and one sheet per datatype; each block is the
       benchmark's Run Count table (Recall, nDCG, QPS, p99, p95 for every search) with the summary table below it
    5. delete the collection in Qdrant (frees its data folder) before the next datatype

  python run_qdrant_datatype_sweep.py                          1M, all five datatypes
  python run_qdrant_datatype_sweep.py --datatypes turbo8 float32
  python run_qdrant_datatype_sweep.py --size 1M --keep-data    keep the collections (no delete)
  python run_qdrant_datatype_sweep.py --check                  only the benchmark script's --check per datatype

Quantizations and on-disk modes (the low-memory mode: full vectors on disk, compressed copy in RAM):
  python run_qdrant_datatype_sweep.py --datatypes turbo16 --quantizations binary binary_2bit turbo_2bit scalar \
         --on-disk both
        every quantization once with the vectors in RAM (on_disk false) and once on disk (on_disk true), i.e. 8 runs
  --on-disk false | true | both (default false); --quant-oversampling N (default 2.0) for every quantized run.
  Quantized runs keep the compressed copy in RAM and rescore with the full vectors (the benchmark script's defaults).

The workbook is rewritten after every datatype, so finished datatypes are kept if a later one fails. If a step
fails, the datatype is marked FAILED in the workbook and the sweep goes on with the next one (its collection is
still deleted, so the disk is freed); --stop-on-error stops instead.

Needs (as for the scripts it uses): run_qdrant_benchmark_with_ram_and_temp_with_sudo_reboot.py and
measure_qdrant_ram.py in the same folder, passwordless `sudo reboot` on the server, openpyxl in the venv.
Run it inside tmux: one datatype takes the load time + 5 searches + a reboot.
"""
import argparse
import csv
import json
import os
import statistics
import subprocess
import sys
import time
import urllib.request
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run_qdrant_benchmark_with_ram_and_temp_with_sudo_reboot as qb  # noqa: E402

BENCH_SCRIPT = os.path.join(HERE, "run_qdrant_benchmark_with_ram_and_temp_with_sudo_reboot.py")
RAM_SCRIPT = os.path.join(HERE, "measure_qdrant_ram.py")
RAM_CSV = os.path.join(HERE, "qdrant_collection_ram_results.csv")
DEFAULT_DATATYPES = ["turbo4", "turbo8", "float16", "turbo16", "float32"]   # smallest first
SWEEP_DIR = os.path.join(HERE, "qdrant_sweeps")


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


def qdrant_version():
    try:
        with urllib.request.urlopen(f"{qb.QDRANT_URL}/", timeout=10) as resp:
            return json.loads(resp.read().decode()).get("version")
    except Exception:  # noqa: BLE001
        return None


def delete_collection(name):
    req = urllib.request.Request(f"{qb.QDRANT_URL}/collections/{name}", method="DELETE")
    with urllib.request.urlopen(req, timeout=300) as resp:
        return resp.status == 200


def config_args(cfg):
    """Benchmark-script arguments for one configuration (datatype, quantization, on-disk, oversampling)."""
    argv = ["--datatype", cfg["datatype"], "--quantization", cfg["quantization"]]
    if cfg["on_disk"]:
        argv.append("--on-disk")
    if cfg["quantization"] != "none":
        argv += ["--quant-oversampling", f"{cfg['oversampling']:g}"]
    return argv


def settings_for(cfg, size):
    """Collection name and a fresh task label for this configuration, the same way the benchmark script makes them."""
    args = qb.parse_args(["--size", size] + config_args(cfg))
    qb.apply_settings(args)
    return qb.COLLECTION_NAME, qb.TASK_LABEL


def run_logged(cmd):
    """Runs a command, its output going to the terminal; returns the exit code."""
    qb.log("   $ " + " ".join(os.path.basename(c) if c.endswith(".py") else c for c in cmd))
    return subprocess.run(cmd).returncode


# ============================================================
# EXCEL
# ============================================================
SUMMARY_FIELDS = [
    # label, (source, key), note
    ("Qdrant version", ("meta", "qdrant_version"), None),
    ("Load Duration (s)", ("bench", "load_duration_s"), "insert + optimize, from the benchmark run"),
    ("Datatype", ("ram", "datatype"), None),
    ("On disk", ("ram", "on_disk"), "False = vectors kept in RAM (memory-mapped, expected cached)"),
    ("Quantization", ("ram", "quantization"), None),
    ("Compressed copy always in RAM", ("bench", "quant_always_ram"), "quantization only"),
    ("Rescore with full vectors", ("bench", "quant_rescore"), "quantization only"),
    ("Oversampling", ("bench", "quant_oversampling"), "candidates fetched = oversampling x k (quantization only)"),
    ("Points", ("ram", "points"), None),
    ("Status", ("ram", "status"), "green = indexing finished"),
    ("Indexed vectors", ("ram", "indexed_vectors"), None),
    ("Segments", ("ram", "segments"), None),
    ("Data Dir Size", ("ram", "data_dir_size"), "du -sh of collections/<name>"),
    ("Data Dir Size (GiB)", ("ram", "data_dir_gib"), None),
    ("Collection RAM (GiB)", None, "n/a: Qdrant has no per-collection memory API"),
    ("Process RES (GiB)", ("ram", "qdrant_res_now_gib"), "qdrant process"),
    ("Process private (GiB)", ("ram", "qdrant_private_now_gib"), "RES - SHR"),
    ("Process shared / file-backed (GiB)", ("ram", "qdrant_shared_now_gib"), "memory-mapped vectors and index files"),
    ("Process peak RES (GiB)", ("ram", "qdrant_peak_res_now_gib"), "since the process started"),
    ("Process swap (GiB)", ("ram", "qdrant_swap_now_gib"), "VmSwap, not counted in RES"),
    ("Process private + swap (GiB)", ("ram", "qdrant_private_plus_swap_now_gib"), "memory that cannot be dropped"),
    ("All container processes RES (GiB)", ("ram", "container_total_res_now_gib"), None),
    ("Board used (GiB)", ("ram", "board_used_now_gib"), "free's used (total - available)"),
    ("Board buff/cache (GiB)", ("ram", "board_buff_cache_now_gib"), None),
    ("Board available (GiB)", ("ram", "board_available_now_gib"), None),
    ("Board swap used (GiB)", ("ram", "swap_used_now_gib"), "zram"),
    ("Reboot until ready + green (s)", ("meta", "restart_s"), "docker stop, sudo reboot, docker start, ready, green"),
    ("RAM measured", ("meta", "ram_when"), None),
]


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
    cols = ["Configuration", "Datatype", "Quantization", "On disk", "Outcome", "Load Duration (s)",
            "Recall (median)", "QPS (median of searches 2-5)",
            "Serial p99 (s, median)", "Process RES (GiB)", "Process private + swap (GiB)",
            "Process shared (GiB)", "Data Dir (GiB)", "Benchmark label"]
    header(ov, 3, cols)
    for i, r in enumerate(results, start=4):
        runs = r["runs"]
        qps = [x["qps"] for x in runs if x["qps"] is not None]
        later = qps[1:] if len(qps) > 1 else qps
        recall = [x["recall"] for x in runs if x["recall"] is not None]
        p99 = [x["p99"] for x in runs if x["p99"] is not None]
        ram = r["ram"] or {}
        values = [r["name"], r["datatype"], r["quantization"], "yes" if r["on_disk"] else "no", r["outcome"],
                  num((r["bench"] or {}).get("load_duration_s")),
                  statistics.median(recall) if recall else None, statistics.median(later) if later else None,
                  statistics.median(p99) if p99 else None, num(ram.get("qdrant_res_now_gib")),
                  num(ram.get("qdrant_private_plus_swap_now_gib")), num(ram.get("qdrant_shared_now_gib")),
                  num(ram.get("data_dir_gib")), r["label"]]
        for col, value in enumerate(values, start=1):
            c = ov.cell(i, col, value)
            c.font = font
            if i % 2:
                c.fill = stripe
    for col in range(1, len(cols) + 1):
        ov.column_dimensions[ov.cell(3, col).column_letter].width = 22
    ov.column_dimensions["A"].width = 34
    ov.column_dimensions["N"].width = 44

    for r in results:
        ws = wb.create_sheet(r["sheet"])
        ws.cell(1, 1, f"Qdrant {r['collection']} ({r['size']}, {r['name']}) | HNSW M={qb.M}, "
                      f"ef_construct={qb.EF_CONSTRUCT}, hnsw_ef={qb.EF_SEARCH}, k={qb.DEFAULT_K}, "
                      f"concurrency={qb.CONCURRENCY} | {r['label']} | {r['outcome']}").font = Font(
            name="Arial", size=13, bold=True)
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
        ws.cell(row, 1, "Summary (RAM after reboot + start, before any search)").font = bold
        row += 1
        header(ws, row, ["Field", "Value", "Note"])
        row += 1
        sources = {"bench": r["bench"] or {}, "ram": r["ram"] or {}, "meta": r["meta"]}
        for label, src, note in SUMMARY_FIELDS:
            value = None if src is None else sources[src[0]].get(src[1])
            value = num(value) if num(value) is not None and src and src[1] not in (
                "datatype", "data_dir_size", "quant_always_ram", "quant_rescore") \
                else value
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

    # everything on one sheet too: each datatype's block (run table + summary) one below the other
    from copy import copy
    stacked = wb.create_sheet("All runs", 1)
    row = 1
    for ws in [w for w in wb.worksheets if w.title not in ("Overview", "All runs")]:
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
# ONE DATATYPE
# ============================================================
def run_datatype(cfg, size, keep_data, results, path, title):
    datatype = cfg["name"]              # tag for the log lines
    collection, label = settings_for(cfg, size)
    r = {"name": cfg["name"], "sheet": cfg["sheet"], "datatype": cfg["datatype"], "quantization": cfg["quantization"],
         "on_disk": cfg["on_disk"], "size": size, "collection": collection, "label": label, "outcome": "running",
         "runs": [], "bench": None, "ram": None,
         "meta": {"qdrant_version": qdrant_version(), "ram_when": None, "restart_s": None}}
    results.append(r)
    qb.log("=" * 70)
    qb.log(f"[{datatype}] collection {collection}, benchmark label {label}")

    def fail(step, detail=""):
        r["outcome"] = f"FAILED at {step}" + (f": {detail}" if detail else "")
        qb.log(f"[{datatype}] [ERROR] {r['outcome']}")

    try:
        # a stale insert checkpoint would make the load skip vectors (the load always starts from scratch here)
        checkpoint = os.path.join(os.getcwd(), f"insert_checkpoint_{collection}.json")
        if os.path.exists(checkpoint):
            os.remove(checkpoint)
            qb.log(f"[{datatype}] removed a leftover insert checkpoint: {checkpoint}")

        qb.log(f"[{datatype}] 1/4 benchmark: load + searches")
        code = run_logged([sys.executable, "-u", BENCH_SCRIPT, "--size", size] + config_args(cfg) + ["--label", label])
        rows = [x for x in read_csv(qb.OUTPUT_CSV) if x.get("task_label") == label]
        r["bench"] = rows[0] if rows else None
        r["runs"] = [{"run": int(num(x.get("search_overall")) or i + 1), "recall": num(x.get("recall")),
                      "ndcg": num(x.get("ndcg")), "qps": num(x.get("qps")),
                      "p99": num(x.get("serial_latency_p99")), "p95": num(x.get("serial_latency_p95"))}
                     for i, x in enumerate(rows)]
        write_workbook(path, title, results)
        if code != 0 or not rows:
            fail("benchmark", f"exit code {code}, {len(rows)} search rows")
            return

        qb.log(f"[{datatype}] 2/4 reboot: docker stop, sudo reboot, docker start, wait for ready + green")
        qb.COLLECTION_NAME = collection
        r["meta"]["restart_s"] = qb.restart_server()
        qb.log(f"[{datatype}]    waiting for Qdrant's RAM to settle")
        qb.wait_for_ram_to_settle()

        qb.log(f"[{datatype}] 3/4 RAM measurement")
        started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        code = run_logged([sys.executable, "-u", RAM_SCRIPT, collection])
        ram_rows = [x for x in read_csv(RAM_CSV) if x.get("collection") == collection
                    and x.get("measured_at", "") >= started]
        r["ram"] = ram_rows[-1] if ram_rows else None
        r["meta"]["ram_when"] = "after reboot + start (ready, green, RAM settled), before any search"
        if code != 0 or not ram_rows:
            fail("RAM measurement", f"exit code {code}")
        else:
            r["outcome"] = "OK"
    except SystemExit as e:              # the benchmark module's fatal() exits; record it and go on
        fail("restart", str(e))
    except Exception as e:  # noqa: BLE001
        fail("unexpected error", str(e))
    finally:
        write_workbook(path, title, results)
        if keep_data:
            qb.log(f"[{datatype}] 4/4 keeping collection {collection} (--keep-data)")
        else:
            qb.log(f"[{datatype}] 4/4 deleting collection {collection} to free its data folder")
            try:
                if collection in (qb.list_collections() or []):
                    delete_collection(collection)
                left = collection in (qb.list_collections() or [])
                qb.log(f"[{datatype}]    {'[WARN] still there' if left else 'deleted'}")
                qb.log("   " + run_on_server_safe("df -h / | tail -1"))
            except Exception as e:  # noqa: BLE001
                qb.log(f"[{datatype}] [WARN] could not delete {collection}: {e}")
        qb.log(f"[{datatype}] done: {r['outcome']} | workbook {path}")


def run_on_server_safe(command):
    try:
        return qb.run_on_server(command + "\n").strip()
    except Exception as e:  # noqa: BLE001
        return f"(could not run '{command}': {e})"


# ============================================================
# MAIN
# ============================================================
def build_configs(datatypes, quantizations, on_disk_mode, oversampling):
    """Every datatype x quantization x on-disk mode, in that order (vectors in RAM before on disk)."""
    modes = {"false": [False], "true": [True], "both": [False, True]}[on_disk_mode]
    configs, used = [], set()
    for dt in datatypes:
        for q in quantizations:
            for disk in modes:
                name = dt + ("" if q == "none" else f" {q}") + (" on disk" if disk else "")
                if q != "none" and oversampling != qb.DEFAULT_QUANT_OVERSAMPLING:
                    name += f" os{oversampling:g}"
                sheet = name.replace(" on disk", " disk")[:31]
                n = 2
                while sheet in used:                       # Excel sheet names must be unique (max 31 chars)
                    sheet = f"{sheet[:28]}~{n}"
                    n += 1
                used.add(sheet)
                configs.append({"name": name, "sheet": sheet, "datatype": dt, "quantization": q, "on_disk": disk,
                                "oversampling": oversampling})
    return configs


def main():
    p = argparse.ArgumentParser(description="Qdrant benchmark + reboot + RAM measurement for several datatypes, "
                                            "quantizations and on-disk modes (see the top of this file).")
    p.add_argument("--size", default="1M", help="collection size (default %(default)s)")
    p.add_argument("--datatypes", nargs="+", default=DEFAULT_DATATYPES,
                   help="datatypes in the order to run (default: %(default)s)")
    p.add_argument("--quantizations", nargs="+", default=["none"],
                   help="quantizations to run for every datatype (default: none), e.g. binary binary_2bit scalar")
    p.add_argument("--on-disk", choices=("false", "true", "both"), default="false",
                   help="vectors in RAM (false), on disk (true), or each configuration both ways (default %(default)s)")
    p.add_argument("--quant-oversampling", type=float, default=qb.DEFAULT_QUANT_OVERSAMPLING,
                   help="oversampling for quantized runs (default %(default)s)")
    p.add_argument("--keep-data", action="store_true", help="do not delete each collection after it is measured")
    p.add_argument("--stop-on-error", action="store_true", help="stop the sweep at the first failed run")
    p.add_argument("--check", action="store_true", help="only run the benchmark script's --check per configuration")
    args = p.parse_args()
    sys.stdout.reconfigure(line_buffering=True)
    configs = build_configs(args.datatypes, args.quantizations, args.on_disk, args.quant_oversampling)

    if args.check:
        for cfg in configs:
            print(f"\n===== {cfg['name']} =====")
            subprocess.run([sys.executable, "-u", BENCH_SCRIPT, "--size", args.size] + config_args(cfg) + ["--check"])
        return

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    kind = "datatype" if args.quantizations == ["none"] and args.on_disk == "false" else "config"
    path = os.path.join(SWEEP_DIR, f"qdrant_{args.size}_{kind}_sweep_{stamp}.xlsx")
    log_path = os.path.expanduser(os.path.join(qb.LOG_DIR, f"qdrant_{args.size}_{kind}_sweep_{stamp}.log"))
    os.makedirs(os.path.dirname(log_path), exist_ok=True)
    qb._LOG_FH = open(log_path, "a", encoding="utf-8")
    title = (f"Qdrant {args.size} sweep ({len(configs)} runs: {', '.join(c['name'] for c in configs)}) | started "
             f"{datetime.now():%Y-%m-%d %H:%M:%S}")
    qb.log(title)
    qb.log(f"Workbook {path} | log {log_path} | collections are "
           + ("kept" if args.keep_data else "deleted after each run"))

    others = [c for c in (qb.list_collections() or [])]
    if others:
        qb.log(f"[NOTE] collections already in Qdrant: {', '.join(others)}. They stay loaded and are counted in "
               "every RAM figure; delete them first for clean per-run numbers")

    # after each reboot, before Qdrant starts: stop databases that start by themselves (Endee's and Milvus's compose
    # files restart their containers at boot), so they do not compete with Qdrant for RAM and CPU
    qb.POST_REBOOT_COMMANDS = list(qb.POST_REBOOT_COMMANDS) + [
        "(cd ~/endee && docker compose down) >/dev/null 2>&1; (cd ~/milvus && docker compose down) >/dev/null 2>&1; "
        "docker stop vespa redis >/dev/null 2>&1; docker ps --format '{{.Names}}'"]

    results = []
    start = time.time()
    for cfg in configs:
        run_datatype(cfg, args.size, args.keep_data, results, path, title)
        if args.stop_on_error and results[-1]["outcome"] != "OK":
            qb.log("--stop-on-error: stopping the sweep")
            break
    qb.log("=" * 70)
    qb.log(f"Sweep finished in {(time.time() - start) / 3600:.1f} h")
    for r in results:
        qb.log(f"   {r['name']:<34} {r['outcome']}")
    qb.log(f"Workbook: {path}")
    qb.log(f"Log: {log_path}")


if __name__ == "__main__":
    main()