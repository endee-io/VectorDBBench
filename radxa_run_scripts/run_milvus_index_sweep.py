#!/usr/bin/env python3
"""
Runs the Milvus benchmark for several indexes one after another, unattended, on a fresh Milvus each time:

  for each index (default: hnsw_sq, ivf_sq8, ivf_rabitq, diskann), vector dtype bfloat16, size 1M:
    1. benchmark: load the collection and run 5 searches
       (run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot.py --size 1M --vector-dtype bfloat16 --index <index>)
       The benchmark script also records the disk used before the load and the PEAK during it (df, every 30 s).
    2. restart the server: docker compose down, sudo reboot, stop Endee / Vespa / Redis / Qdrant if they started by
       themselves, docker compose up -d, wait until Milvus is up and the collection is loaded, RAM settled
    3. RAM measurement: measure_milvus_ram.py <collection>  ("after reboot + load, before any search")
    4. write the results into one Excel workbook: an Overview sheet comparing the indexes, an "All runs" sheet with
       every index's block one below the other, and one sheet per index (run table incl. the 16-client p99 for F6,
       summary table below it)
    5. wipe Milvus: docker compose down, delete the milvus / etcd / minio data folders, docker compose up -d.
       Dropping a collection is not enough: Milvus deletes its files only hours later (garbage collection), and
       one 1M load peaks at ~13 GB, so several runs would fill the eMMC.

  python run_milvus_index_sweep.py                                 1M bfloat16: hnsw_sq ivf_sq8 ivf_rabitq diskann
  python run_milvus_index_sweep.py --indexes ivf_rabitq diskann
  python run_milvus_index_sweep.py --indexes hnsw_sq hnsw_pq hnsw_prq ivf_sq8 ivf_rabitq diskann \
         --sq-types SQ4U SQ6 SQ8
        every quantizing index; hnsw_sq once per scalar quantizer (8 runs)
  python run_milvus_index_sweep.py --indexes ivf_rabitq --extra "--ivf-probes 32"
        --extra is added to every benchmark run (any of the benchmark script's index options)
  python run_milvus_index_sweep.py --check                         only the benchmark script's --check per index

Before the first run Milvus must be up (cd ~/milvus && docker compose up -d) and EMPTY: if it holds collections
the sweep stops, unless --wipe-existing (deletes them all first; back them up before). After the last index Milvus
is wiped too, unless --keep-last.

The workbook is rewritten after every index, so finished ones are kept if a later one fails. A failed index is
marked FAILED and the sweep goes on with the next one (Milvus is still wiped); --stop-on-error stops instead.

Needs: run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot.py and measure_milvus_ram.py in the same folder,
passwordless `sudo reboot` (and du) on the server, openpyxl in the venv. Run it inside tmux.
"""
import argparse
import csv
import os
import shlex
import statistics
import subprocess
import sys
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot as mb  # noqa: E402

BENCH_SCRIPT = os.path.join(HERE, "run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot.py")
RAM_SCRIPT = os.path.join(HERE, "measure_milvus_ram.py")
RAM_CSV = os.path.join(HERE, "milvus_collection_ram_results.csv")
DEFAULT_INDEXES = ["hnsw_sq", "ivf_sq8", "ivf_rabitq", "diskann"]
SWEEP_DIR = os.path.join(HERE, "milvus_sweeps")
WIPE_FOLDERS = ("milvus", "etcd", "minio")          # subfolders of MILVUS_VOLUMES_DIR made by Milvus's compose file
# after each reboot, before Milvus starts: stop databases that start by themselves (Endee's compose file restarts its
# containers at boot), so they do not compete with Milvus for RAM and CPU. Other containers (e.g. nface) are left alone
STOP_OTHERS = ("(cd ~/endee && docker compose down) >/dev/null 2>&1; docker stop vespa redis qdrant >/dev/null 2>&1; "
               "docker ps --format '{{.Names}}'")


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


def milvus_version():
    return mb._with_client(lambda c: c.get_server_version())


def settings_for(cfg):
    """Collection name, a fresh task label and the index description, the same way the benchmark script makes them."""
    args = mb.parse_args(bench_args(cfg))
    mb.apply_settings(args)
    return mb.COLLECTION_NAME, mb.TASK_LABEL, mb.index_desc(), mb.index_tags()[1] or mb.INDEX


def bench_args(cfg):
    return ["--size", cfg["size"], "--vector-dtype", cfg["dtype"], "--index", cfg["index"]] + cfg["extra"]


def run_logged(cmd):
    """Runs a command, its output going to the terminal; returns the exit code."""
    mb.log("   $ " + " ".join(os.path.basename(c) if c.endswith(".py") else c for c in cmd))
    return subprocess.run(cmd).returncode


def run_on_server_safe(command):
    try:
        return mb.run_on_server(command + "\n").strip()
    except Exception as e:  # noqa: BLE001
        return f"(could not run '{command}': {e})"


def wipe_milvus(start_again=True):
    """docker compose down, delete Milvus's data folders, docker compose up -d (unless start_again is False).
    The folders belong to root, so they are deleted from inside a throw-away container of the Milvus image
    (no sudo needed)."""
    vol = mb.MILVUS_VOLUMES_DIR.rstrip("/")
    if not vol.endswith("/volumes") or vol.count("/") < 3:
        mb.fatal(f"refusing to wipe {vol!r}: MILVUS_VOLUMES_DIR should be the compose 'volumes' folder")
    folders = " ".join(f"/v/{f}" for f in WIPE_FOLDERS)
    # no `set -e`: Milvus is started again even if the delete fails, and WIPE_OK is printed only when the folders
    # are really gone. The throw-away container runs as root (-u 0:0): the Milvus image's default user cannot
    # delete MinIO's files.
    script = (
        f"cd {mb.MILVUS_COMPOSE_DIR} || exit 1\n"
        f"IMG=$({mb.MILVUS_COMPOSE_CMD} config --images 2>/dev/null | grep -m1 'milvusdb/milvus')\n"
        f"[ -n \"$IMG\" ] || IMG=$(docker inspect -f '{{{{.Config.Image}}}}' {mb.MAIN_CONTAINER} 2>/dev/null)\n"
        "echo \"image $IMG\"\n"
        f"{mb.MILVUS_COMPOSE_CMD} down 2>&1\n"
        f"docker run --rm -u 0:0 --entrypoint sh -v {vol}:/v \"$IMG\" -c 'rm -rf {folders}' 2>&1 | tail -5\n"
        f"LEFT=$(ls -A {vol} 2>&1)\n"
        "if [ -z \"$LEFT\" ]; then echo WIPE_OK; else echo \"WIPE_FAILED, still there: $LEFT\"; fi\n"
        + (f"{mb.MILVUS_COMPOSE_CMD} up -d 2>&1\n" if start_again else "")
        + "exit 0\n"
    )
    mb.log(f"   wiping Milvus: {mb.MILVUS_COMPOSE_CMD} down, delete {vol}/{{{','.join(WIPE_FOLDERS)}}}"
           + (f", {mb.MILVUS_COMPOSE_CMD} up -d" if start_again else ""))
    try:
        out = mb.run_on_server(script, timeout=900)
    except Exception as e:  # noqa: BLE001
        mb.fatal(f"wiping Milvus failed: {e}")
    mb.log_block(out)
    if "WIPE_OK" not in out.split():
        mb.fatal("wiping Milvus failed (see above)")
    if start_again:
        mb.wait_for_milvus()
        names = mb.list_collections()
        if names:
            mb.fatal(f"Milvus still has collections after the wipe: {', '.join(names)}")
    mb.log("   " + run_on_server_safe(f"df -h {mb.MILVUS_VOLUMES_DIR} | tail -1"))


# ============================================================
# EXCEL
# ============================================================
TEXT_KEYS = {"vector_dtype", "index", "index_settings", "index_state", "vector_type", "milvus_version", "ram_when",
             "data_dir_size"}
SUMMARY_FIELDS = [
    # label, (source, key), note
    ("Milvus version", ("meta", "milvus_version"), None),
    ("Load Duration (s)", ("bench", "load_duration_s"), "insert + index + compaction, from the benchmark run"),
    ("Vector dtype", ("bench", "vector_dtype"), None),
    ("Index", ("bench", "index"), None),
    ("Index settings", ("bench", "index_settings"), None),
    ("Rows", ("ram", "rows"), None),
    ("Vector field type", ("ram", "vector_type"), None),
    ("Index state", ("ram", "index_state"), None),
    ("Indexed rows", ("ram", "indexed_rows"), None),
    ("Disk used before load (GiB)", ("bench", "disk_used_before_load_gib"), "df used on the data filesystem"),
    ("Disk peak increase during load (GiB)", ("bench", "disk_peak_increase_load_gib"),
     "highest df used during the load minus before it: what a load needs free"),
    ("Data dir after load (GiB)", ("bench", "data_dir_after_load_gib"), "du of milvus + etcd + minio"),
    ("Data dir after reboot (GiB)", ("ram", "data_dir_gib"),
     "Milvus deletes compacted files later (garbage collection), so the settled size can be lower"),
    ("Collection RAM (GiB)", None, "n/a: Milvus has no simple per-collection memory API"),
    ("Process RES (GiB)", ("ram", "milvus_res_now_gib"), "milvus process (milvus-standalone)"),
    ("Process private (GiB)", ("ram", "milvus_private_now_gib"), "RES - SHR"),
    ("Process shared / file-backed (GiB)", ("ram", "milvus_shared_now_gib"), "SHR"),
    ("Process peak RES (GiB)", ("ram", "milvus_peak_res_now_gib"), "since the process started"),
    ("Process swap (GiB)", ("ram", "milvus_swap_now_gib"), "VmSwap, not counted in RES"),
    ("Process private + swap (GiB)", ("ram", "milvus_private_plus_swap_now_gib"), "memory that cannot be dropped"),
    ("All Milvus containers RES (GiB)", ("ram", "all_milvus_res_now_gib"), "milvus + etcd + minio"),
    ("Board used (GiB)", ("ram", "board_used_now_gib"), "free's used (total - available)"),
    ("Board buff/cache (GiB)", ("ram", "board_buff_cache_now_gib"), None),
    ("Board available (GiB)", ("ram", "board_available_now_gib"), None),
    ("Board swap used (GiB)", ("ram", "swap_used_now_gib"), "zram"),
    ("Reboot until loaded (s)", ("meta", "restart_s"), "compose down, sudo reboot, compose up, collection loaded"),
    ("Collection load after reboot (s)", ("meta", "reload_s"), None),
    ("RAM measured", ("meta", "ram_when"), None),
]


def write_workbook(path, title, results):
    from copy import copy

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

    def med(values):
        values = [v for v in values if v is not None]
        return statistics.median(values) if values else None

    wb = Workbook()
    ov = wb.active
    ov.title = "Overview"
    ov.cell(1, 1, title).font = Font(name="Arial", size=13, bold=True)
    cols = ["Configuration", "Index", "Outcome", "Load Duration (s)", "Recall (median)",
            "QPS (median of searches 2-5)", "Serial p99 (s, median)", "16-client p99 (s, median)",
            "Process RES (GiB)", "Process private + swap (GiB)", "Process shared (GiB)",
            "All Milvus containers RES (GiB)", "Board available (GiB)", "Disk peak increase during load (GiB)",
            "Data dir after load (GiB)", "Data dir after reboot (GiB)", "Benchmark label"]
    header(ov, 3, cols)
    for i, r in enumerate(results, start=4):
        runs, bench, ram = r["runs"], r["bench"] or {}, r["ram"] or {}
        qps = [x["qps"] for x in runs if x["qps"] is not None]
        values = [r["desc"], r["index"], r["outcome"], num(bench.get("load_duration_s")),
                  med(x["recall"] for x in runs), med(qps[1:] if len(qps) > 1 else qps),
                  med(x["p99"] for x in runs), med(x["conc_p99"] for x in runs),
                  num(ram.get("milvus_res_now_gib")), num(ram.get("milvus_private_plus_swap_now_gib")),
                  num(ram.get("milvus_shared_now_gib")), num(ram.get("all_milvus_res_now_gib")),
                  num(ram.get("board_available_now_gib")), num(bench.get("disk_peak_increase_load_gib")),
                  num(bench.get("data_dir_after_load_gib")), num(ram.get("data_dir_gib")), r["label"]]
        for col, value in enumerate(values, start=1):
            c = ov.cell(i, col, value)
            c.font = font
            if i % 2:
                c.fill = stripe
    for col in range(1, len(cols) + 1):
        ov.column_dimensions[ov.cell(3, col).column_letter].width = 22
    ov.column_dimensions["A"].width = 52
    ov.column_dimensions[ov.cell(3, len(cols)).column_letter].width = 50

    for r in results:
        ws = wb.create_sheet(r["sheet"])
        ws.cell(1, 1, f"Milvus {r['collection']} ({r['size']}, {r['dtype']}) | {r['desc']} | k={mb.DEFAULT_K}, "
                      f"concurrency={mb.CONCURRENCY} | {r['label']} | {r['outcome']}").font = Font(
            name="Arial", size=13, bold=True)
        row = 3
        ws.cell(row, 1, "Benchmark run (load + searches)").font = bold
        row += 1
        header(ws, row, ["Run Count", "Recall", "nDCG", "QPS", "Latency (p99) in s", "Latency (p95) in s",
                         "16-client p99 in s"])
        row += 1
        for n, x in enumerate(r["runs"]):
            for col, value in enumerate([x["run"], x["recall"], x["ndcg"], x["qps"], x["p99"], x["p95"],
                                         x["conc_p99"]], start=1):
                c = ws.cell(row, col, value)
                c.font = font
                if n % 2:
                    c.fill = stripe
            row += 1
        if not r["runs"]:
            ws.cell(row, 1, "no search results (see the outcome above)").font = font
            row += 1
        row += 2
        ws.cell(row, 1, "Summary (RAM after reboot + load, before any search)").font = bold
        row += 1
        header(ws, row, ["Field", "Value", "Note"])
        row += 1
        sources = {"bench": r["bench"] or {}, "ram": r["ram"] or {}, "meta": r["meta"]}
        for label, src, note in SUMMARY_FIELDS:
            value = None if src is None else sources[src[0]].get(src[1])
            if src and src[1] not in TEXT_KEYS and num(value) is not None:
                value = num(value)
            ws.cell(row, 1, label).font = bold
            c = ws.cell(row, 2, "" if value in (None, "") else value)
            c.font, c.alignment = font, left
            if note:
                ws.cell(row, 3, note).font = font
            row += 1
        ws.column_dimensions["A"].width = 38
        for letter in "BDEFG":
            ws.column_dimensions[letter].width = 20
        ws.column_dimensions["C"].width = 44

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
    for letter, width in (("A", 38), ("B", 20), ("C", 44), ("D", 20), ("E", 20), ("F", 20), ("G", 20)):
        stacked.column_dimensions[letter].width = width

    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp.xlsx"
    wb.save(tmp)
    os.replace(tmp, path)


# ============================================================
# ONE INDEX
# ============================================================
def run_index(cfg, wipe_after, results, path, title):
    collection, label, desc, tag = settings_for(cfg)
    name = cfg["index"]
    r = {"index": name, "sheet": cfg["sheet"], "desc": desc, "size": cfg["size"], "dtype": cfg["dtype"],
         "collection": collection, "label": label, "outcome": "running", "runs": [], "bench": None, "ram": None,
         "meta": {"milvus_version": milvus_version(), "ram_when": None, "restart_s": None, "reload_s": None}}
    results.append(r)
    started_at = time.time()
    mb.log("=" * 70)
    mb.log(f"[{name}] {desc} | collection {collection}, benchmark label {label}")

    def fail(step, detail=""):
        r["outcome"] = f"FAILED at {step}" + (f": {detail}" if detail else "")
        mb.log(f"[{name}] [ERROR] {r['outcome']}")

    try:
        # a stale insert checkpoint would make the load skip vectors (the load always starts from scratch here)
        checkpoint = os.path.join(os.getcwd(), f"insert_checkpoint_{collection}.json")
        if os.path.exists(checkpoint):
            os.remove(checkpoint)
            mb.log(f"[{name}] removed a leftover insert checkpoint: {checkpoint}")

        mb.log(f"[{name}] 1/4 benchmark: load + searches")
        code = run_logged([sys.executable, "-u", BENCH_SCRIPT] + bench_args(cfg) + ["--label", label])
        rows = [x for x in read_csv(mb.OUTPUT_CSV) if x.get("task_label") == label]
        r["bench"] = rows[0] if rows else None
        r["runs"] = [{"run": int(num(x.get("search_overall")) or i + 1), "recall": num(x.get("recall")),
                      "ndcg": num(x.get("ndcg")), "qps": num(x.get("qps")),
                      "p99": num(x.get("serial_latency_p99")), "p95": num(x.get("serial_latency_p95")),
                      "conc_p99": num(x.get("conc_latency_p99"))}
                     for i, x in enumerate(rows)]
        write_workbook(path, title, results)
        if code != 0 or not rows:
            fail("benchmark", f"exit code {code}, {len(rows)} search rows")
            return

        mb.log(f"[{name}] 2/4 reboot: compose down, sudo reboot, compose up -d, wait until loaded")
        mb.COLLECTION_NAME = collection
        r["meta"]["restart_s"], r["meta"]["reload_s"] = mb.restart_server()
        mb.log(f"[{name}]    waiting for Milvus's RAM to settle")
        mb.wait_for_ram_to_settle()

        mb.log(f"[{name}] 3/4 RAM measurement")
        started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        code = run_logged([sys.executable, "-u", RAM_SCRIPT, collection])
        ram_rows = [x for x in read_csv(RAM_CSV) if x.get("collection") == collection
                    and x.get("measured_at", "") >= started]
        r["ram"] = ram_rows[-1] if ram_rows else None
        r["meta"]["ram_when"] = "after reboot + compose up (collection loaded, RAM settled), before any search"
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
        if wipe_after:
            mb.log(f"[{name}] 4/4 wiping Milvus to free the disk for the next index")
            try:
                wipe_milvus(start_again=True)
            except (SystemExit, Exception) as e:  # noqa: BLE001
                mb.log(f"[{name}] [ERROR] wipe failed: {e}")
                raise SystemExit(1) from None
        else:
            mb.log(f"[{name}] 4/4 keeping {collection} (--keep-last)")
        mb.log(f"[{name}] done in {(time.time() - started_at) / 3600:.1f} h: {r['outcome']} | workbook {path}")


# ============================================================
# MAIN
# ============================================================
def build_configs(indexes, size, dtype, extra, sq_types):
    """One configuration per index; hnsw_sq once per scalar quantizer in sq_types."""
    configs, used = [], set()
    for index in indexes:
        if index not in mb.INDEX_TYPES:
            sys.exit(f"unknown index {index!r}; choose from {', '.join(mb.INDEX_TYPES)}")
        variants = [["--sq-type", t] for t in sq_types] if index == "hnsw_sq" else [[]]
        for variant in variants:
            cfg = {"index": index, "size": size, "dtype": dtype, "extra": list(extra) + variant}
            sheet = settings_for(cfg)[3][:31]
            n = 2
            while sheet in used:                       # Excel sheet names must be unique (max 31 chars)
                sheet = f"{sheet[:28]}~{n}"
                n += 1
            used.add(sheet)
            cfg["sheet"] = sheet
            configs.append(cfg)
    return configs


def main():
    p = argparse.ArgumentParser(description="Milvus benchmark + reboot + RAM measurement for several indexes, on a "
                                            "fresh Milvus each time (see the top of this file).")
    p.add_argument("--size", default="1M", help="collection size (default %(default)s)")
    p.add_argument("--vector-dtype", default="bfloat16", type=str.lower, choices=sorted(mb.VECTOR_DTYPES),
                   help="vector dtype (default %(default)s)")
    p.add_argument("--indexes", nargs="+", default=DEFAULT_INDEXES, type=str.lower,
                   help=f"indexes in the order to run (default: %(default)s; all: {' '.join(mb.INDEX_TYPES)})")
    p.add_argument("--sq-types", nargs="+", default=["SQ8"], type=str.upper, choices=mb.SQ_TYPES,
                   help="hnsw_sq runs once per scalar quantizer listed (default: %(default)s)")
    p.add_argument("--extra", default="", help='extra benchmark-script options for every run, e.g. "--ivf-probes 32"')
    p.add_argument("--wipe-existing", action="store_true",
                   help="Milvus already holds collections: delete them all before the first run")
    p.add_argument("--keep-last", action="store_true", help="do not wipe Milvus after the last index")
    p.add_argument("--stop-on-error", action="store_true", help="stop the sweep at the first failed index")
    p.add_argument("--check", action="store_true", help="only run the benchmark script's --check per index")
    args = p.parse_args()
    sys.stdout.reconfigure(line_buffering=True)
    extra = shlex.split(args.extra)
    if "--sq-type" in extra:
        sys.exit("use --sq-types instead of --sq-type in --extra")
    configs = build_configs(args.indexes, args.size, args.vector_dtype, extra, args.sq_types)

    if args.check:
        for cfg in configs:
            print(f"\n===== {cfg['index']} =====")
            subprocess.run([sys.executable, "-u", BENCH_SCRIPT] + bench_args(cfg) + ["--check"])
        return

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    path = os.path.join(SWEEP_DIR, f"milvus_{args.size}_{args.vector_dtype}_index_sweep_{stamp}.xlsx")
    log_path = os.path.expanduser(os.path.join(mb.LOG_DIR, f"milvus_{args.size}_index_sweep_{stamp}.log"))
    os.makedirs(os.path.dirname(log_path), exist_ok=True)
    mb._LOG_FH = open(log_path, "a", encoding="utf-8")
    title = (f"Milvus {args.size} {args.vector_dtype} index sweep ({len(configs)} runs: "
             f"{', '.join(c['sheet'] for c in configs)}"
             + (f"; extra {args.extra}" if extra else "") + f") | started {datetime.now():%Y-%m-%d %H:%M:%S}")
    mb.log(title)
    mb.log(f"Workbook {path} | log {log_path} | Milvus is wiped after every index"
           + (" except the last" if args.keep_last else ""))

    if not mb.milvus_ready():
        mb.fatal(f"Milvus is not up at http://{mb.MILVUS_HOST}:{mb.MILVUS_HEALTH_PORT}/healthz; start it first "
                 f"(cd {mb.MILVUS_COMPOSE_DIR} && {mb.MILVUS_COMPOSE_CMD} up -d)")
    mb.check_containers()
    mb.check_restart_setup(fail=True)
    existing = mb.list_collections()
    if existing is None:
        mb.fatal("could not list Milvus's collections (is pymilvus installed in this venv?)")
    if existing:
        if not args.wipe_existing:
            mb.fatal(f"Milvus already holds collections: {', '.join(existing)}. The sweep wipes Milvus between runs, "
                     "so back them up and rerun with --wipe-existing")
        mb.log(f"Deleting the existing collections first (--wipe-existing): {', '.join(existing)}")
        wipe_milvus(start_again=True)
    if "diskann" in args.indexes:
        mb.log("DISKANN setup (Milvus config):")
        mb.check_diskann_setup()
    mb.log("   " + run_on_server_safe(f"df -h {mb.MILVUS_VOLUMES_DIR} | tail -1"))

    mb.POST_REBOOT_COMMANDS = list(mb.POST_REBOOT_COMMANDS) + [STOP_OTHERS]

    results = []
    start = time.time()
    for i, cfg in enumerate(configs):
        last = i == len(configs) - 1
        stop = False
        try:
            run_index(cfg, wipe_after=not (last and args.keep_last), results=results, path=path, title=title)
        except SystemExit:
            mb.log("Could not wipe Milvus after the run, so the next index might not fit: stopping the sweep")
            stop = True
        if stop or (args.stop_on_error and results[-1]["outcome"] != "OK"):
            if not stop:
                mb.log("--stop-on-error: stopping the sweep")
            break
    mb.log("=" * 70)
    mb.log(f"Sweep finished in {(time.time() - start) / 3600:.1f} h")
    for r in results:
        mb.log(f"   {r['desc']:<60} {r['outcome']}")
    mb.log(f"Workbook: {path}")
    mb.log(f"Log: {log_path}")


if __name__ == "__main__":
    main()