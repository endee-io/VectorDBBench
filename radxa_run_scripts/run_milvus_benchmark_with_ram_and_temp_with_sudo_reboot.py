#!/usr/bin/env python3
"""
Runs a VectorDBBench benchmark against Milvus (standalone, Docker Compose on the Radxa) and records Milvus's RAM
and the server's temperature / CPU speed. Same structure as the Endee, Qdrant and Vespa scripts: same flags,
CSV, Excel summary (with SUDO REBOOT rows) and log file.

Examples (on the client, inside the VectorDBBench venv):
  python run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot.py --size 1M --vector-dtype bfloat16
        load 1M (built-in Cohere 768D), then 5 searches, top-k 30 (HNSW M=16, ef_construction=128, ef=128)
  python run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot.py --size 2M --vector-dtype float32 --k 100
  python run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot.py --size 1M --vector-dtype bfloat16 --search-only
  python run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot.py --size 1M --search-only --reboots 1
        5 searches, then on the server: docker compose down, sudo reboot, docker compose up -d, then 5 more
  python run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot.py --size 10M --check
  python run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot.py --help

--index (default hnsw: HNSW as before; its collection names and labels are unchanged):
  hnsw_sq     HNSW + scalar quantization       --sq-type SQ8 (SQ4U/SQ6/SQ8/BF16/FP16/FP32), --refine (default none)
  hnsw_pq     HNSW + product quantization      --pq-m 96 --pq-nbits 8, --refine (default SQ8)
  hnsw_prq    HNSW + product residual quant.   --pq-nbits 8 --prq-nrq 2, --refine (default SQ8); VectorDBBench
                                               always uses pq_m 32 for PRQ
  ivf_flat    IVF, full vectors                --ivf-lists 1024 --ivf-probes 64
  ivf_sq8     IVF + 8-bit scalar quantization  --ivf-lists 1024 --ivf-probes 64
  ivf_rabitq  IVF + RaBitQ (1 bit)             --ivf-lists 1024 --ivf-probes 64 --rbq-bits-query 0, --refine (SQ8)
  diskann     DiskANN (Vamana graph + PQ, on disk)  --search-list 128; needs queryNode.enableDisk (checked)
--refine none|SQ6|SQ8|BF16|FP16|FP32 keeps refine data in the index and re-ranks --refine-k (default 2) x k
candidates with it. Every index build gets its own collection name (e.g. VectorDBBench768D1MBf16IvfRabitqL1024RefSq8)
and label (milvus_1M_bfloat16_ivf_rabitq_l1024_refsq8_k30_run1); search settings that differ from the defaults
(ef, nprobe, search list, refine-k) are added to the label.
  python run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot.py --size 1M --index ivf_rabitq
  python run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot.py --size 1M --index hnsw_sq --sq-type SQ8
During a load, the disk usage (df) is sampled every DISK_SAMPLE_INTERVAL_LOAD seconds; the peak increase over the
disk usage before the load is recorded (Milvus rewrites segments while compacting, so the peak is far above the
settled size).

--size: 500K, 1M and 10M use VectorDBBench's built-in datasets (Performance1536D500K, Performance768D1M,
Performance768D10M = Cohere 10M); other sizes use the custom dataset custom_768d_<n> (PerformanceCustomDataset).
--vector-dtype: float32 (default in VectorDBBench), float16, bfloat16 or int8 (VectorDBBench's vector_dtype
FLOAT32 / FLOAT16 / BFLOAT16 / INT8). int8 can also take --int8-max-abs. Every dtype gets its own collection name
by default (VectorDBBench768D1MBf16, ...), and Milvus keeps several collections side by side.

Milvus standalone runs as three containers: milvus-standalone (the server, process "milvus"), milvus-etcd
(metadata) and milvus-minio (object storage for the data). RAM (read on the server from /proc of the processes of
all MILVUS_CONTAINERS, via docker top):
  milvus process  = the Milvus server in MAIN_CONTAINER: RES, private (RssAnon), shared/file-backed
                    (RssFile + RssShmem), swap (VmSwap, not part of RES) and private + swap
  all Milvus      = sum over every process of the three containers (milvus + etcd + minio)
  board           = free (used = total - available), the same as in the other scripts
A loaded collection stays in Milvus's memory, so the process RAM covers every LOADED collection: for
per-collection numbers keep only the measured collection loaded (the script warns if others are loaded).
Milvus has no simple per-collection memory API, so "Collection RAM" stays empty in the summary.

Milvus only searches collections that are loaded into memory. After a load, VectorDBBench builds the index and
loads the collection itself. For --search-only (and after a reboot) the script loads the collection if Milvus
has not, and records how long that took.

--reboots needs passwordless sudo for reboot on the server (see the Endee script for the one-time setup).
"""
import argparse
import csv
import glob
import json
import os
import re
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime

# ============================================================
# CONFIGURATION
# ============================================================
# --- Milvus / benchmark ---
MILVUS_HOST = "172.16.23.51"
MILVUS_PORT = 19530                           # gRPC port (--uri for vectordbbench)
MILVUS_HEALTH_PORT = 9091                     # http://<host>:9091/healthz
MILVUS_URI = f"http://{MILVUS_HOST}:{MILVUS_PORT}"
DATASET_LOCAL_DIR = "/home/launchx/vectordataset"
DEFAULT_SIZE = "1M"
DEFAULT_K = 30
DEFAULT_DTYPE = "bfloat16"
# --vector-dtype value -> (name part for collections, bytes per value for the disk estimate)
VECTOR_DTYPES = {"float32": ("F32", 4), "float16": ("F16", 2), "bfloat16": ("Bf16", 2), "int8": ("Int8", 1)}
M = 16
EF_CONSTRUCTION = 128
DEFAULT_EF_SEARCH = 128                       # --ef-search (HNSW indexes)
EF_SEARCH = DEFAULT_EF_SEARCH
# --- index (--index); HNSW stays the default, so earlier runs keep their collection names and labels ---
# --index value -> (VectorDBBench subcommand, Milvus index type)
INDEX_TYPES = {
    "hnsw": ("milvushnsw", "HNSW"),
    "hnsw_sq": ("milvushnswsq", "HNSW_SQ"),
    "hnsw_pq": ("milvushnswpq", "HNSW_PQ"),
    "hnsw_prq": ("milvushnswprq", "HNSW_PRQ"),
    "ivf_flat": ("milvusivfflat", "IVF_FLAT"),
    "ivf_sq8": ("milvusivfsq8", "IVF_SQ8"),
    "ivf_rabitq": ("milvusivfrabitq", "IVF_RABITQ"),
    "diskann": ("milvusdiskann", "DISKANN"),
}
DEFAULT_INDEX = "hnsw"
HNSW_INDEXES = ("hnsw", "hnsw_sq", "hnsw_pq", "hnsw_prq")
IVF_INDEXES = ("ivf_flat", "ivf_sq8", "ivf_rabitq")
REFINE_INDEXES = ("hnsw_sq", "hnsw_pq", "hnsw_prq", "ivf_rabitq")     # indexes that can keep refine data
SQ_TYPES = ("SQ4U", "SQ6", "SQ8", "BF16", "FP16", "FP32")
REFINE_TYPES = ("none", "SQ6", "SQ8", "BF16", "FP16", "FP32")
DEFAULT_SQ_TYPE = "SQ8"                       # --sq-type (HNSW_SQ)
DEFAULT_PQ_M = 96                             # --pq-m (HNSW_PQ): sub-vectors, must divide 768 (8 dims each)
DEFAULT_PQ_NBITS = 8                          # --pq-nbits (HNSW_PQ / HNSW_PRQ)
DEFAULT_PRQ_NRQ = 2                           # --prq-nrq (HNSW_PRQ)
DEFAULT_IVF_LISTS = 1024                      # --ivf-lists (nlist)
DEFAULT_IVF_PROBES = 64                       # --ivf-probes (nprobe)
DEFAULT_RBQ_BITS_QUERY = 0                    # --rbq-bits-query (IVF_RABITQ): 0 = query not quantized
# --refine: refine data kept in the index and used to re-rank refine_k x k candidates ("none" = no refine)
DEFAULT_REFINE = {"hnsw_sq": "none", "hnsw_pq": "SQ8", "hnsw_prq": "SQ8", "ivf_rabitq": "SQ8"}
DEFAULT_REFINE_K = 2.0                        # --refine-k (like Qdrant's oversampling 2.0)
DEFAULT_SEARCH_LIST = 128                     # --search-list (DISKANN), must be >= k; same as HNSW ef
DISK_SAMPLE_INTERVAL_LOAD = 30                # seconds between disk-usage samples during a load (peak disk)
SEARCHES_PER_ROUND = 5
NUM_PER_BATCH = 1000
CONCURRENCY = 16
CONCURRENCY_DURATION = 30
COOLDOWN_BEFORE_EACH_SEARCH = True
LOAD_TIMEOUT = 360000
OPTIMIZE_TIMEOUT = 360000

BUILTIN_CASES = {
    "500K": {"case_type": "Performance1536D500K", "dim": 1536, "dataset_dir": "openai/openai_medium_500k"},
    "1M": {"case_type": "Performance768D1M", "dim": 768, "dataset_dir": "cohere/cohere_medium_1m"},
    "10M": {"case_type": "Performance768D10M", "dim": 768, "dataset_dir": "cohere/cohere_large_10m"},
}
CUSTOM_DIM = 768

# Set by apply_settings()
CASE_TYPE = None
DATASET_DIM = CUSTOM_DIM
DATASET_DIR = None
DATASET_NAME = None
DATASET_SIZE = None
CUSTOM_CASE_NAME = None
COLLECTION_NAME = None
VECTOR_DTYPE = DEFAULT_DTYPE
INT8_MAX_ABS = None
K = DEFAULT_K
TASK_LABEL = None
DB_LABEL = None
INDEX = DEFAULT_INDEX
SQ_TYPE = DEFAULT_SQ_TYPE
PQ_M = DEFAULT_PQ_M
PQ_NBITS = DEFAULT_PQ_NBITS
PRQ_NRQ = DEFAULT_PRQ_NRQ
IVF_LISTS = DEFAULT_IVF_LISTS
IVF_PROBES = DEFAULT_IVF_PROBES
RBQ_BITS_QUERY = DEFAULT_RBQ_BITS_QUERY
REFINE = "none"
REFINE_K = DEFAULT_REFINE_K
SEARCH_LIST = DEFAULT_SEARCH_LIST

# --- Server ---
SERVER_SSH = "radxa@172.16.23.51"
MILVUS_COMPOSE_DIR = "~/milvus"               # folder on the server with Milvus's docker-compose.yml
MILVUS_COMPOSE_CMD = "docker compose"
MAIN_CONTAINER = "milvus-standalone"
MAIN_PROCESS = "milvus"                       # process name of the Milvus server
MILVUS_CONTAINERS = ["milvus-standalone", "milvus-etcd", "milvus-minio"]
MILVUS_VOLUMES_DIR = "/home/radxa/milvus/volumes"   # host folder with the milvus / etcd / minio data
DISK_FACTOR = 9.0                             # rough PEAK disk = raw vector bytes x this (1M bf16 HNSW: 13 GiB
                                              # right after the load for 1.43 GiB of raw vectors; ~3x once settled)

# --- Restart between rounds (--reboots) ---
REBOOT_TIMEOUT = 900
POST_REBOOT_SETTLE = 60
MILVUS_READY_TIMEOUT = 1800
COLLECTION_LOAD_TIMEOUT = 7200                # loading a big collection into memory can take a while
MILVUS_UNREACHABLE_TIMEOUT = 600              # give up waiting when Milvus cannot be reached for this long (crashed)
POST_REBOOT_COMMANDS = []

# --- RAM settle after load ---
SETTLE_INTERVAL = 10
SETTLE_SAMPLES = 3
SETTLE_TOLERANCE = 0.01
SETTLE_MAX_WAIT = 900

# --- Temperature ---
COOLDOWN_THRESHOLD_C = 70.0
COOLDOWN_CHECK_INTERVAL = 120
COOLDOWN_MAX_WAIT = 300
TEMP_SAMPLE_INTERVAL_LOAD = 300
TEMP_SAMPLE_INTERVAL_SEARCH = 10

# --- Output ---
RESULTS_DIR = ""
HERE = os.path.dirname(os.path.abspath(__file__))
OUTPUT_CSV = os.path.join(HERE, "milvus_benchmark_results.csv")
SUMMARY_XLSX_DIR = os.path.join(HERE, "milvus_benchmark_summaries")
LOG_DIR = "~/benchmark_logs"

GIB = 1024 ** 3


# ============================================================
# LOGGING
# ============================================================
_LOG_FH = None
_OUT_LOCK = threading.Lock()


def _emit(text):
    with _OUT_LOCK:
        sys.stdout.write(text)
        sys.stdout.flush()
        if _LOG_FH:
            _LOG_FH.write(text)
            _LOG_FH.flush()


def log(msg=""):
    _emit(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] {msg}\n")


def log_block(text, indent="      "):
    for line in text.splitlines():
        if line.strip():
            log(indent + line.rstrip())


def fatal(msg):
    log(f"[ERROR] {msg}")
    sys.exit(1)


def problem(msg, fail):
    if fail:
        fatal(msg)
    log(f"   [PROBLEM] {msg}")


def try_measure(fn, what):
    try:
        return fn()
    except Exception as e:  # noqa: BLE001
        log(f"   [WARN] could not read {what}: {e}")
        return None


def gib(n):
    return None if n is None else round(n / GIB, 3)


# ============================================================
# SERVER COMMANDS
# ============================================================
def _ssh_cmd():
    return ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", SERVER_SSH]


def run_on_server(script, timeout=60):
    cmd = _ssh_cmd() + ["bash -s"] if SERVER_SSH else ["bash", "-s"]
    proc = subprocess.run(cmd, input=script, text=True, capture_output=True, timeout=timeout)
    if proc.returncode != 0:
        raise RuntimeError(f"command failed (exit {proc.returncode}) using {' '.join(cmd)}\n"
                           f"{proc.stdout.strip()}\n{proc.stderr.strip()}")
    return proc.stdout


def server_boot_id():
    try:
        return run_on_server("cat /proc/sys/kernel/random/boot_id\n", timeout=20).strip() or None
    except Exception:  # noqa: BLE001
        return None


# ============================================================
# RAM (all processes of the Milvus containers)
# ============================================================
def _ram_shell_script():
    containers = " ".join(MILVUS_CONTAINERS)
    return (
        f"for c in {containers}; do docker top $c -eo pid,comm 2>/dev/null | awk -v c=$c 'NR>1 {{print c, $1, $2}}'; "
        "done | while read cont pid comm; do [ -r /proc/$pid/status ] || continue; "
        "awk -v k=$cont -v p=$pid -v c=$comm '/^(VmRSS|VmHWM|RssAnon|RssFile|RssShmem|VmSwap):/ {v[$1]=$2} "
        "END {print \"PROC\", k, p, c, v[\"VmRSS:\"]+0, v[\"VmHWM:\"]+0, v[\"RssAnon:\"]+0, v[\"RssFile:\"]+0, "
        "v[\"RssShmem:\"]+0, v[\"VmSwap:\"]+0}' /proc/$pid/status; done\n"
        "free -b | awk '/^Mem:/ {print \"SYS_TOTAL\", $2; print \"SYS_USED\", $3; "
        "print \"SYS_BUFF_CACHE\", $6; print \"SYS_AVAILABLE\", $7}'\n"
        "free -b | awk '/^Swap:/ {print \"SYS_SWAP_USED\", $3}'\n"
        f"docker stats --no-stream --format 'DOCKER_MEM {{{{.MemUsage}}}}' {containers} 2>/dev/null || true\n"
    )


_SIZE_UNITS = {"b": 1, "kib": 1024, "mib": 1024 ** 2, "gib": 1024 ** 3, "tib": 1024 ** 4,
               "kb": 1e3, "mb": 1e6, "gb": 1e9, "tb": 1e12}


def _parse_size(text):
    m = re.match(r"\s*([\d.]+)\s*([A-Za-z]+)", text)
    if not m or m.group(2).lower() not in _SIZE_UNITS:
        raise ValueError(f"Cannot parse memory size: {text!r}")
    return float(m.group(1)) * _SIZE_UNITS[m.group(2).lower()]


def parse_ram_output(stdout):
    procs = []
    r = {"docker_mem": None, "sys_total": None, "sys_used": None, "sys_buff_cache": None,
         "sys_available": None, "sys_swap_used": None}
    keys = {"SYS_TOTAL": "sys_total", "SYS_USED": "sys_used", "SYS_BUFF_CACHE": "sys_buff_cache",
            "SYS_AVAILABLE": "sys_available", "SYS_SWAP_USED": "sys_swap_used"}
    docker_total = 0.0
    for line in stdout.splitlines():
        parts = line.split()
        if not parts:
            continue
        if parts[0] == "PROC" and len(parts) == 10:
            cont, pid, comm = parts[1], parts[2], parts[3]
            rss, hwm, anon, file_, shmem, swap = map(int, parts[4:10])
            procs.append({"container": cont, "pid": pid, "comm": comm, "res": rss * 1024, "peak_res": hwm * 1024,
                          "private": anon * 1024, "shared": (file_ + shmem) * 1024, "swap": swap * 1024,
                          "private_plus_swap": (anon + swap) * 1024})
        elif parts[0] in keys and len(parts) == 2:
            r[keys[parts[0]]] = float(parts[1])
        elif line.startswith("DOCKER_MEM "):
            try:
                docker_total += _parse_size(line[len("DOCKER_MEM "):].split("/")[0])
                r["docker_mem"] = docker_total
            except ValueError:
                pass
    if not procs:
        raise RuntimeError(f"no processes found in the Milvus containers {MILVUS_CONTAINERS} (are they running?)\n"
                           f"{stdout}")
    nodes = [p for p in procs if p["container"] == MAIN_CONTAINER and p["comm"].startswith(MAIN_PROCESS)]
    r["node"] = max(nodes, key=lambda p: p["res"]) if nodes else None
    r["total"] = {key: sum(p[key] for p in procs) for key in ("res", "private", "shared", "swap", "private_plus_swap")}
    r["per_container"] = {}
    for p in procs:
        c = r["per_container"].setdefault(p["container"], {"res": 0, "private": 0, "swap": 0})
        for key in ("res", "private", "swap"):
            c[key] += p[key]
    r["procs"] = sorted(procs, key=lambda p: p["res"], reverse=True)
    return r


def measure_ram():
    return parse_ram_output(run_on_server(_ram_shell_script()))


def ram_value(r, part, key):
    """part: 'node' (the milvus process), 'total' (all Milvus containers) or None (board / docker keys)."""
    if r is None:
        return None
    src = r.get(part) if part else r
    return None if not src else gib(src.get(key))


def container_value(r, container, key):
    if r is None:
        return None
    c = r.get("per_container", {}).get(container)
    return None if c is None else gib(c.get(key))


def ram_columns(stage, r):
    cols = {
        f"milvus_res_{stage}_gib": ram_value(r, "node", "res"),
        f"milvus_private_{stage}_gib": ram_value(r, "node", "private"),
        f"milvus_shared_{stage}_gib": ram_value(r, "node", "shared"),
        f"milvus_peak_res_{stage}_gib": ram_value(r, "node", "peak_res"),
        f"milvus_swap_{stage}_gib": ram_value(r, "node", "swap"),
        f"milvus_private_plus_swap_{stage}_gib": ram_value(r, "node", "private_plus_swap"),
        f"all_milvus_res_{stage}_gib": ram_value(r, "total", "res"),
        f"all_milvus_private_{stage}_gib": ram_value(r, "total", "private"),
        f"all_milvus_shared_{stage}_gib": ram_value(r, "total", "shared"),
        f"all_milvus_swap_{stage}_gib": ram_value(r, "total", "swap"),
    }
    for container in MILVUS_CONTAINERS:
        short = container.replace("milvus-", "").replace("-", "_")
        cols[f"{short}_res_{stage}_gib"] = container_value(r, container, "res")
    cols.update({
        f"docker_mem_{stage}_gib": ram_value(r, None, "docker_mem"),
        f"board_used_{stage}_gib": ram_value(r, None, "sys_used"),
        f"board_buff_cache_{stage}_gib": ram_value(r, None, "sys_buff_cache"),
        f"board_available_{stage}_gib": ram_value(r, None, "sys_available"),
        f"swap_used_{stage}_gib": ram_value(r, None, "sys_swap_used"),
    })
    return cols


def describe_ram(r):
    if r is None:
        return "RAM unavailable"
    node = r["node"]
    node_text = (f"milvus RES {gib(node['res'])} GiB = private {gib(node['private'])} + shared {gib(node['shared'])}"
                 f" (+ {gib(node['swap'])} in swap)" if node else "milvus process NOT FOUND")
    per = ", ".join(f"{c.replace('milvus-', '')} {gib(v['res'])}" for c, v in r.get("per_container", {}).items())
    return (f"{node_text} | all Milvus containers RES {gib(r['total']['res'])} (private {gib(r['total']['private'])},"
            f" swap {gib(r['total']['swap'])}) [{per}] | board used {gib(r['sys_used'])}, available "
            f"{gib(r['sys_available'])} of {gib(r['sys_total'])} GiB, swap used {gib(r['sys_swap_used'])}")


def wait_for_ram_to_settle():
    start, history, last = time.time(), [], None
    while True:
        r = try_measure(measure_ram, "Milvus RAM")
        elapsed = time.time() - start
        if r is not None:
            last = r
            history.append(r["total"]["res"])
            log(f"   t={elapsed:4.0f}s  all Milvus RES {gib(r['total']['res'])} GiB, milvus "
                f"{ram_value(r, 'node', 'res')} GiB")
            recent = history[-SETTLE_SAMPLES:]
            if len(recent) == SETTLE_SAMPLES and max(recent) - min(recent) <= SETTLE_TOLERANCE * max(recent):
                return last, round(elapsed), True
        if elapsed >= SETTLE_MAX_WAIT:
            log(f"   [WARN] RAM still changing after {SETTLE_MAX_WAIT}s, recording the latest reading")
            return last, round(elapsed), False
        time.sleep(SETTLE_INTERVAL)


# ============================================================
# MILVUS: readiness, collections, load state, data dir size
# ============================================================
def milvus_ready():
    """True when Milvus answers its health check (http://<host>:9091/healthz)."""
    try:
        with urllib.request.urlopen(f"http://{MILVUS_HOST}:{MILVUS_HEALTH_PORT}/healthz", timeout=10) as resp:
            return resp.status == 200
    except Exception:  # noqa: BLE001
        return False


def _client():
    from pymilvus import MilvusClient
    return MilvusClient(uri=MILVUS_URI, timeout=60)


def _with_client(fn, default=None):
    client = None
    try:
        client = _client()
        return fn(client)
    except Exception as e:  # noqa: BLE001
        log(f"   [WARN] Milvus API call failed: {e}")
        return default
    finally:
        try:
            if client is not None:
                client.close()
        except Exception:  # noqa: BLE001
            pass


def list_collections():
    return _with_client(lambda c: list(c.list_collections()))


def _state_name(state):
    text = str(state.get("state") if isinstance(state, dict) else state)
    return text.split(".")[-1].split(":")[-1].strip(" <>")


def load_state(name=None):
    """'Loaded', 'Loading', 'NotLoad', 'NotExist' or None."""
    return _with_client(lambda c: _state_name(c.get_load_state(collection_name=name or COLLECTION_NAME)))


def loaded_collections():
    names = list_collections() or []
    return [n for n in names if load_state(n) == "Loaded"]


def collection_rows():
    """(row count or None, note)."""
    names = list_collections()
    if names is None:
        return None, "could not reach Milvus"
    if COLLECTION_NAME not in names:
        return None, "not found"
    stats = _with_client(lambda c: c.get_collection_stats(collection_name=COLLECTION_NAME))
    if not stats:
        return None, "could not read stats"
    return int(stats.get("row_count", 0)), f"load state {load_state()}"


def index_progress():
    """(indexed rows, total rows, index state) of the collection's vector index, best effort."""
    def read(c):
        names = c.list_indexes(collection_name=COLLECTION_NAME)
        if not names:
            return None
        info = c.describe_index(collection_name=COLLECTION_NAME, index_name=names[0])
        return info.get("indexed_rows"), info.get("total_rows"), info.get("state"), info.get("index_type")
    return _with_client(read)


def milvus_container_state():
    """Status, exit code and OOM flag of the Milvus containers, plus any out-of-memory kills in the kernel log."""
    try:
        return run_on_server(
            "docker ps -a --filter name=milvus --format '{{.Names}}: {{.Status}}'\n"
            f"docker inspect -f '{{{{.Name}}}} status={{{{.State.Status}}}} exit={{{{.State.ExitCode}}}} "
            f"oom_killed={{{{.State.OOMKilled}}}} restarts={{{{.RestartCount}}}}' {MAIN_CONTAINER} 2>&1\n"
            "(sudo -n dmesg -T 2>/dev/null || dmesg -T 2>/dev/null) | grep -i -E 'out of memory|killed process' "
            "| tail -5 || true\n", timeout=60)
    except Exception as e:  # noqa: BLE001
        return f"(could not read the container state: {e})"


def ensure_loaded():
    """Loads the collection into Milvus's memory if it is not loaded yet; returns the seconds it took (0 if
    it already was). Stops after MILVUS_UNREACHABLE_TIMEOUT seconds without any answer from Milvus (crashed)."""
    state = load_state()
    if state == "Loaded":
        log(f"   {COLLECTION_NAME} is loaded in Milvus")
        return 0
    log(f"   {COLLECTION_NAME} load state {state}: loading it into memory (no search)")
    start = time.time()
    _with_client(lambda c: c.load_collection(collection_name=COLLECTION_NAME, timeout=COLLECTION_LOAD_TIMEOUT))
    unreachable_since = None
    while True:
        state = load_state()
        if state == "Loaded":
            break
        now = time.time()
        if state is None:
            unreachable_since = unreachable_since or now
            if now - unreachable_since > MILVUS_UNREACHABLE_TIMEOUT:
                log("   Milvus containers and kernel out-of-memory messages:")
                log_block(milvus_container_state())
                fatal(f"Milvus has not answered for {MILVUS_UNREACHABLE_TIMEOUT}s while loading {COLLECTION_NAME}: "
                      "it probably crashed (exit 137 / oom_killed=true / 'Killed process' above = out of memory)")
        else:
            unreachable_since = None
        if now - start > COLLECTION_LOAD_TIMEOUT:
            fatal(f"{COLLECTION_NAME} was not loaded within {COLLECTION_LOAD_TIMEOUT}s")
        time.sleep(10)
    seconds = round(time.time() - start)
    log(f"   {COLLECTION_NAME} loaded in {seconds}s")
    return seconds


_DU_WARNED = False


def data_dir_size():
    """(du -sh text, GiB, path) of Milvus's data folder (milvus + etcd + minio, all collections).
    etcd keeps its data readable only by root, so `sudo -n du` is used when passwordless sudo allows it;
    otherwise plain du, which leaves those folders out (a warning says so)."""
    global _DU_WARNED
    script = (f"D={MILVUS_VOLUMES_DIR}\n"
              "if sudo -n du -sB1 \"$D\" >/dev/null 2>&1; then DU='sudo -n du'; echo SUDO yes; else DU=du; echo SUDO no; fi\n"
              "echo \"PATH $D\"\n$DU -sB1 \"$D\" 2>/dev/null | cut -f1\n$DU -sh \"$D\" 2>/dev/null | cut -f1\n")
    try:
        words = run_on_server(script, timeout=300).split()   # ["SUDO", yes|no, "PATH", path, bytes used on disk, human]
        if words[1] == "no" and not _DU_WARNED:
            log("   [WARN] no passwordless sudo for du, so root-only folders (etcd) are left out of the data dir "
                "size. Allow it once on the server: echo 'radxa ALL=(root) NOPASSWD: /usr/bin/du' | "
                "sudo tee /etc/sudoers.d/benchmark-du && sudo chmod 440 /etc/sudoers.d/benchmark-du")
            _DU_WARNED = True
        return words[5], gib(int(words[4])), words[3] + ("" if words[1] == "yes" else " (without root-only folders)")
    except Exception as e:  # noqa: BLE001
        log(f"   [WARN] could not read the size of the Milvus data folder (set MILVUS_VOLUMES_DIR): {e}")
        return None, None, None


def disk_used_bytes():
    """Bytes used on the filesystem that holds Milvus's data (df), or None. Cheap enough to sample often."""
    try:
        return int(run_on_server(f"df -B1 --output=used {MILVUS_VOLUMES_DIR} | tail -1\n", timeout=20).split()[-1])
    except Exception:  # noqa: BLE001
        return None


# ============================================================
# INDEX (--index): description, name tags, VectorDBBench arguments
# ============================================================
def merge_target_mb():
    """MILVUS_FORCE_MERGE_TARGET_MB as passed to VectorDBBench (caps the merged segment size), or None = unlimited."""
    value = os.environ.get("MILVUS_FORCE_MERGE_TARGET_MB", "").strip()
    return int(value) if value.isdigit() else None


def index_desc():
    """Human-readable index settings, e.g. 'IVF_RABITQ nlist=1024 nprobe=64 rbq_bits_query=0 refine SQ8 x2'."""
    return _index_desc() + (f" | segments capped at {merge_target_mb()} MB" if merge_target_mb() else "")


def _index_desc():
    name = INDEX_TYPES[INDEX][1]
    if INDEX in HNSW_INDEXES:
        text = f"{name} M={M} ef_construction={EF_CONSTRUCTION} ef={EF_SEARCH}"
    elif INDEX in IVF_INDEXES:
        text = f"{name} nlist={IVF_LISTS} nprobe={IVF_PROBES}"
    else:
        text = f"{name} search_list={SEARCH_LIST}"
    if INDEX == "hnsw_sq":
        text += f" sq_type={SQ_TYPE}"
    if INDEX in ("hnsw_pq", "hnsw_prq"):
        text += f" pq_m={PQ_M if INDEX == 'hnsw_pq' else '32 (fixed by VectorDBBench)'} nbits={PQ_NBITS}"
    if INDEX == "hnsw_prq":
        text += f" nrq={PRQ_NRQ}"
    if INDEX == "ivf_rabitq":
        text += f" rbq_bits_query={RBQ_BITS_QUERY}"
    if INDEX in REFINE_INDEXES:
        text += " no refine" if REFINE == "none" else f" refine {REFINE} x{REFINE_K:g}"
    return text


def index_tags():
    """(collection-name tag, label tag) of the index build settings; both empty for plain HNSW, so earlier HNSW
    runs keep their names. Search-time settings (ef, nprobe, search_list, refine_k) only go into the label."""
    if INDEX == "hnsw":
        build = []
    elif INDEX == "hnsw_sq":
        build = ["hnsw_sq", SQ_TYPE.lower()]
    elif INDEX == "hnsw_pq":
        build = ["hnsw_pq", f"m{PQ_M}", f"b{PQ_NBITS}"]
    elif INDEX == "hnsw_prq":
        build = ["hnsw_prq", f"b{PQ_NBITS}", f"rq{PRQ_NRQ}"]
    elif INDEX in IVF_INDEXES:
        build = [INDEX, f"l{IVF_LISTS}"]
    else:
        build = [INDEX]
    if INDEX in REFINE_INDEXES and REFINE != "none":
        build.append(f"ref{REFINE.lower()}")
    search = []
    if INDEX in HNSW_INDEXES and INDEX != "hnsw" and EF_SEARCH != DEFAULT_EF_SEARCH:
        search.append(f"ef{EF_SEARCH}")
    if INDEX in IVF_INDEXES and IVF_PROBES != DEFAULT_IVF_PROBES:
        search.append(f"p{IVF_PROBES}")
    if INDEX == "ivf_rabitq" and RBQ_BITS_QUERY != DEFAULT_RBQ_BITS_QUERY:
        search.append(f"q{RBQ_BITS_QUERY}")
    if INDEX == "diskann" and SEARCH_LIST != DEFAULT_SEARCH_LIST:
        search.append(f"sl{SEARCH_LIST}")
    if INDEX in REFINE_INDEXES and REFINE != "none" and REFINE_K != DEFAULT_REFINE_K:
        search.append(f"rk{REFINE_K:g}".replace(".", "p"))
    collection_tag = "".join(part[:1].upper() + part[1:] for p in build for part in p.split("_"))
    return collection_tag, "_".join(build + search)


def index_command_args():
    """VectorDBBench subcommand + index arguments for the current --index."""
    args = [INDEX_TYPES[INDEX][0]]
    if INDEX in HNSW_INDEXES:
        args += ["--m", str(M), "--ef-construction", str(EF_CONSTRUCTION), "--ef-search", str(EF_SEARCH)]
    if INDEX == "hnsw_sq":
        args += ["--sq-type", SQ_TYPE]
        if SQ_TYPE == "SQ4U":
            # SQ4U shares one value range over all dimensions: with COSINE Milvus would quantize the raw vectors, so
            # VectorDBBench normalises them and searches with IP instead (same ranking)
            args.append("--cosine-via-ip")
    if INDEX in ("hnsw_pq", "hnsw_prq"):
        args += ["--nbits", str(PQ_NBITS), "--pq-m", str(PQ_M)]
    if INDEX == "hnsw_prq":
        args += ["--nrq", str(PRQ_NRQ)]
    if INDEX in IVF_INDEXES:
        args += ["--lists", str(IVF_LISTS), "--probes", str(IVF_PROBES)]
    if INDEX == "ivf_rabitq":
        args += ["--rbq-bits-query", str(RBQ_BITS_QUERY)]
    if INDEX in REFINE_INDEXES:
        # VectorDBBench requires all three; with refine off the type is not used (FP32 = always a valid value)
        args += ["--refine", "false" if REFINE == "none" else "true",
                 "--refine-type", "FP32" if REFINE == "none" else REFINE, "--refine-k", f"{REFINE_K:g}"]
    if INDEX == "diskann":
        args += ["--search-list", str(SEARCH_LIST)]
    return args


def check_diskann_setup():
    """DISKANN needs the query node to load disk indexes (queryNode.enableDisk): print what Milvus is configured with."""
    try:
        out = run_on_server(
            f"docker exec {MAIN_CONTAINER} sh -c 'grep -H -n -E \"enableDisk|diskCapacityLimit\" "
            "/milvus/configs/milvus.yaml /milvus/configs/user.yaml 2>/dev/null' || true\n", timeout=30)
    except Exception as e:  # noqa: BLE001
        log(f"   [WARN] could not read Milvus's config for DISKANN: {e}")
        return
    lines = [line.strip() for line in out.splitlines() if line.strip()]
    if not lines:
        log("   [WARN] queryNode.enableDisk not found in /milvus/configs/{milvus,user}.yaml; check it yourself")
    for line in lines:
        log(f"   {line}")
    if any("enableDisk" in line and "false" in line.lower() for line in lines):
        log("   [WARN] enableDisk is false somewhere above: DISKANN collections may fail to load. The value in "
            "user.yaml wins over milvus.yaml")


# ============================================================
# TEMPERATURE / CPU SPEED / GOVERNOR (same as the Endee script)
# ============================================================
_TEMP_SHELL_SCRIPT = (
    "for z in /sys/class/thermal/thermal_zone*; do "
    "echo \"TEMP $(cat $z/type) $(cat $z/temp)\"; done\n"
    "for p in /sys/devices/system/cpu/cpufreq/policy*; do "
    "echo \"FREQ $(basename $p) $(cat $p/scaling_cur_freq) $(cat $p/cpuinfo_max_freq)\"; "
    "echo \"GOV $(basename $p) $(cat $p/scaling_governor 2>/dev/null)\"; done\n"
)


def parse_temp_output(stdout):
    zones, freqs, govs = {}, {}, {}
    for line in stdout.splitlines():
        parts = line.split()
        try:
            if len(parts) == 3 and parts[0] == "TEMP":
                zones[parts[1].replace("-thermal", "")] = int(parts[2]) / 1000
            elif len(parts) == 4 and parts[0] == "FREQ":
                freqs[parts[1]] = (int(parts[2]) // 1000, int(parts[3]) // 1000)
            elif len(parts) == 3 and parts[0] == "GOV":
                govs[parts[1]] = parts[2]
        except ValueError:
            continue
    if not zones:
        raise RuntimeError(f"No temperature readings in:\n{stdout}")
    top_max = max((mx for _, mx in freqs.values()), default=None)
    big_now = [cur for cur, mx in freqs.values() if mx == top_max]
    return {"zones": zones, "max_c": max(zones.values()), "freqs": freqs,
            "min_big_mhz": min(big_now) if big_now else None,
            "governor": ",".join(sorted(set(govs.values()))) or None}


def measure_temp():
    return parse_temp_output(run_on_server(_TEMP_SHELL_SCRIPT))


def temp_value(t):
    return None if t is None else round(t["max_c"], 1)


def describe_temp(t):
    if t is None:
        return "temperature unavailable"
    zones = " ".join(f"{name} {c:.1f}" for name, c in t["zones"].items())
    freqs = " ".join(f"{p} {cur}/{mx}" for p, (cur, mx) in t["freqs"].items())
    return f"hottest {t['max_c']:.1f}C | {zones} | CPU MHz now/max: {freqs} | governor {t['governor']}"


def summarize_temps(samples):
    temps = [s["max_c"] for s in samples]
    bigs = [s["min_big_mhz"] for s in samples if s["min_big_mhz"] is not None]
    return (round(max(temps), 1) if temps else None, min(bigs) if bigs else None)


def cool_down():
    start = time.time()
    while True:
        t = try_measure(measure_temp, "temperature")
        elapsed = time.time() - start
        log(f"   t={elapsed:4.0f}s  {describe_temp(t)}")
        if t is not None and t["max_c"] < COOLDOWN_THRESHOLD_C:
            log(f"   below {COOLDOWN_THRESHOLD_C}C, starting search")
            return t, round(elapsed), True
        if elapsed >= COOLDOWN_MAX_WAIT:
            log(f"   [WARN] not below {COOLDOWN_THRESHOLD_C}C after {COOLDOWN_MAX_WAIT}s, starting search anyway")
            return t, round(elapsed), False
        wait = min(COOLDOWN_CHECK_INTERVAL, COOLDOWN_MAX_WAIT - elapsed)
        log(f"   at or above {COOLDOWN_THRESHOLD_C}C, checking again in {wait:.0f}s")
        time.sleep(wait)


def log_server_activity():
    try:
        log_block(run_on_server("uptime\necho 'busiest processes (average CPU % since each started):'\n"
                                "ps -eo pid,comm,%cpu,%mem --sort=-%cpu | head -8\n"))
    except Exception as e:  # noqa: BLE001
        log(f"   [WARN] could not read server activity: {e}")


# ============================================================
# CHECKS
# ============================================================
def dataset_folder():
    if CASE_TYPE:
        candidates = (os.path.join(DATASET_LOCAL_DIR, DATASET_DIR),)
    else:
        candidates = (os.path.join(DATASET_LOCAL_DIR, DATASET_NAME, DATASET_NAME),
                      os.path.join(DATASET_LOCAL_DIR, DATASET_NAME))
    for folder in candidates:
        if glob.glob(os.path.join(folder, "*.parquet")):
            return folder
    return None


def ground_truth_depth(folder):
    path = os.path.join(folder, "neighbors.parquet")
    if not os.path.exists(path):
        return None
    try:
        import pyarrow.parquet as pq
        table = pq.read_table(path)
        for name in table.column_names:
            col = table.column(name)
            if len(col) and isinstance(col[0].as_py(), (list, tuple)):
                return len(col[0].as_py())
    except Exception:  # noqa: BLE001
        return None
    return None


def check_dataset(fail):
    folder = dataset_folder()
    if not folder:
        expected = (os.path.join(DATASET_LOCAL_DIR, DATASET_DIR) if CASE_TYPE
                    else f"{DATASET_LOCAL_DIR}/{DATASET_NAME}/{DATASET_NAME}")
        problem(f"no .parquet files for dataset '{DATASET_NAME}' (expected in {expected})", fail)
        return
    log(f"   dataset files: {folder}")
    if not os.path.exists(os.path.join(folder, "neighbors.parquet")):
        problem(f"no neighbors.parquet (ground truth) in {folder}", fail)
        return
    depth = ground_truth_depth(folder)
    if depth is None:
        log(f"   [WARN] could not read the ground truth depth; make sure it is >= k ({K})")
    elif depth < K:
        problem(f"--k {K}, but neighbors.parquet has only {depth} neighbors per query", fail)
    else:
        log(f"   ground truth: {depth} neighbors per query (enough for k={K})")


def check_collection_for_search(fail, force):
    count, note = collection_rows()
    if count is None:
        problem(f"collection {COLLECTION_NAME}: {note}; run without --search-only to load it, or set --collection",
                fail)
    elif count != DATASET_SIZE:
        msg = f"{COLLECTION_NAME} has {count:,} rows, expected {DATASET_SIZE:,}"
        if force:
            log(f"   [WARN] {msg}; continuing because of --force")
        else:
            problem(msg + "; reload it, or add --force", fail)
    else:
        log(f"   {COLLECTION_NAME}: {count:,} rows, as expected ({note})")


def check_other_collections():
    names = list_collections()
    if names is None:
        log("   [WARN] could not list Milvus's collections")
        return
    log(f"   collections in Milvus: {', '.join(names) or 'none'}")
    others_loaded = [n for n in names if n != COLLECTION_NAME and load_state(n) == "Loaded"]
    if others_loaded:
        log(f"   [NOTE] other collections are LOADED: {', '.join(others_loaded)}. Milvus keeps loaded collections in "
            "memory, so the RAM figures include them. For per-collection RAM, release them first "
            "(MilvusClient.release_collection) or drop them")


def check_disk_space():
    need = DATASET_SIZE * DATASET_DIM * VECTOR_DTYPES[VECTOR_DTYPE][1] / GIB * DISK_FACTOR
    try:
        avail = int(run_on_server(f"df -B1 --output=avail {MILVUS_VOLUMES_DIR} | tail -1\n").split()[-1]) / GIB
    except Exception as e:  # noqa: BLE001
        log(f"   [WARN] could not read free disk space in {MILVUS_VOLUMES_DIR}: {e}")
        return
    log(f"   server disk: {avail:.1f} GiB free in {MILVUS_VOLUMES_DIR}; rough need {need:.1f} GiB "
        f"(raw vectors x {DISK_FACTOR}; refine DISK_FACTOR once a load has been measured)")
    if avail < need:
        log("   [WARN] may not fit")


def check_containers():
    try:
        names = run_on_server("docker ps --format '{{.Names}}'\n").split()
    except Exception as e:  # noqa: BLE001
        log(f"   [WARN] could not list running containers: {e}")
        return
    missing = [c for c in MILVUS_CONTAINERS if c not in names]
    if missing:
        log(f"   [PROBLEM] Milvus containers not running: {', '.join(missing)} "
            f"(cd {MILVUS_COMPOSE_DIR} && {MILVUS_COMPOSE_CMD} up -d)")
    else:
        log(f"   Milvus containers running: {', '.join(MILVUS_CONTAINERS)}")
    others = [n for n in names if n not in MILVUS_CONTAINERS]
    if others:
        log(f"   [PROBLEM] other containers are running: {', '.join(others)}. They compete for RAM/CPU and make the "
            "results unfair; stop them first (Endee: cd ~/endee && docker compose down; docker stop vespa qdrant)")


def check_restart_setup(fail):
    if not SERVER_SSH:
        problem("--reboots needs SERVER_SSH", fail)
        return
    try:
        out = run_on_server(
            f"cd {MILVUS_COMPOSE_DIR} && {MILVUS_COMPOSE_CMD} config --services >/dev/null 2>&1 "
            "&& echo COMPOSE_OK || echo COMPOSE_FAIL\n"
            "sudo -n -l reboot >/dev/null 2>&1 && echo SUDO_OK || echo SUDO_FAIL\n")
    except Exception as e:  # noqa: BLE001
        problem(f"could not check the restart setup: {e}", fail)
        return
    if "COMPOSE_OK" in out:
        log(f"   docker compose file found in {MILVUS_COMPOSE_DIR}")
    else:
        problem(f"`{MILVUS_COMPOSE_CMD}` has no valid compose file in {MILVUS_COMPOSE_DIR} on the server "
                "(set MILVUS_COMPOSE_DIR)", fail)
    if "SUDO_OK" in out:
        log("   passwordless `sudo reboot` allowed")
    else:
        problem("the server needs passwordless sudo for reboot (see the Endee script for the setup)", fail)


# ============================================================
# RESTART (between rounds)
# ============================================================
def wait_for_milvus(timeout=MILVUS_READY_TIMEOUT):
    start = time.time()
    while True:
        process_ok = False
        try:
            process_ok = measure_ram()["node"] is not None
        except Exception:  # noqa: BLE001
            pass
        if process_ok and milvus_ready():
            log(f"   Milvus is up ({time.time() - start:.0f}s after compose up)")
            return
        if time.time() - start > timeout:
            fatal(f"Milvus was not up within {timeout}s after `{MILVUS_COMPOSE_CMD} up -d`")
        time.sleep(10)


def restart_server():
    """docker compose down, sudo reboot, wait for the new boot, docker compose up -d, wait for Milvus, make sure
    the collection is loaded. Returns (seconds for the whole restart, seconds spent loading the collection)."""
    start = time.time()
    old_boot = server_boot_id()
    if old_boot is None:
        fatal("cannot reach the server before the restart")
    log(f"   {MILVUS_COMPOSE_CMD} down (in {MILVUS_COMPOSE_DIR})")
    try:
        log_block(run_on_server(f"cd {MILVUS_COMPOSE_DIR} && {MILVUS_COMPOSE_CMD} down 2>&1\n", timeout=600))
    except Exception as e:  # noqa: BLE001
        fatal(f"`{MILVUS_COMPOSE_CMD} down` failed: {e}")
    log("   sudo reboot")
    try:
        proc = subprocess.run(_ssh_cmd() + ["sudo -n reboot"], text=True, capture_output=True, timeout=60)
        err = (proc.stderr or "").lower()
        if "password" in err or "not allowed" in err or "may not run" in err:
            fatal(f"sudo refused the reboot: {proc.stderr.strip()}")
    except subprocess.TimeoutExpired:
        pass
    log(f"   waiting for the server to come back (up to {REBOOT_TIMEOUT}s)")
    time.sleep(20)
    while True:
        boot = server_boot_id()
        if boot and boot != old_boot:
            break
        if time.time() - start > REBOOT_TIMEOUT:
            fatal(f"the server did not come back within {REBOOT_TIMEOUT}s")
        time.sleep(10)
    log(f"   server is back {time.time() - start:.0f}s after the restart began; settling {POST_REBOOT_SETTLE}s")
    time.sleep(POST_REBOOT_SETTLE)
    for command in POST_REBOOT_COMMANDS:
        log(f"   post-reboot command: {command}")
        try:
            log_block(run_on_server(command + "\n", timeout=120))
        except Exception as e:  # noqa: BLE001
            log(f"   [WARN] post-reboot command failed: {e}")
    log(f"   {MILVUS_COMPOSE_CMD} up -d (in {MILVUS_COMPOSE_DIR})")
    try:
        log_block(run_on_server(f"cd {MILVUS_COMPOSE_DIR} && {MILVUS_COMPOSE_CMD} up -d 2>&1\n", timeout=600))
    except Exception as e:  # noqa: BLE001
        fatal(f"`{MILVUS_COMPOSE_CMD} up -d` failed: {e}")
    wait_for_milvus()
    load_seconds = ensure_loaded()
    return round(time.time() - start), load_seconds


# ============================================================
# EXCEL SUMMARY
# ============================================================
_XLSX_WARNED = False


def summary_header_rows(s):
    ram = s["ram"]
    dtype_note = f"int8_max_abs {INT8_MAX_ABS}" if INT8_MAX_ABS is not None else None
    return [
        ("Load Duration:", s["load_duration"], "s" if s["load_duration"] is not None else
         "not loaded in this run (--search-only)"),
        ("Vector dtype:", VECTOR_DTYPE, dtype_note),
        ("Index:", index_desc(), None),
        ("Collection load into memory (s):", s["load_into_memory_s"],
         "only when the script had to load it (search-only / after reboot)"),
        ("Data Dir Size:", s["dir_h"], f"{s['dir_gib']} GiB, du -sh {s['dir_path']} (all Milvus data)"
         if s["dir_h"] else None),
        ("Disk used before load (GiB):", s.get("disk_before_gib"), "df used on the data filesystem"),
        ("Disk peak increase during load (GiB):", s.get("disk_peak_increase_gib"),
         f"highest df used during the load (sampled every {DISK_SAMPLE_INTERVAL_LOAD}s) minus before the load"),
        ("Collection RAM (GiB):", None, "n/a: Milvus has no simple per-collection memory API"),
        ("Process RES (GiB):", ram_value(ram, "node", "res"), "milvus process (milvus-standalone)"),
        ("Process private (GiB):", ram_value(ram, "node", "private"), "RES - SHR"),
        ("Process shared / file-backed (GiB):", ram_value(ram, "node", "shared"), "SHR"),
        ("Process swap (GiB):", ram_value(ram, "node", "swap"), "VmSwap: moved to swap, not counted in RES"),
        ("Process private + swap (GiB):", ram_value(ram, "node", "private_plus_swap"),
         "memory that cannot be dropped"),
        ("All Milvus containers RES (GiB):", ram_value(ram, "total", "res"), "milvus + etcd + minio"),
        ("All Milvus containers private + swap (GiB):", ram_value(ram, "total", "private_plus_swap"), None),
        ("Board used (GiB):", ram_value(ram, None, "sys_used"), "free's used (total - available)"),
        ("Board available (GiB):", ram_value(ram, None, "sys_available"), None),
        ("Board swap used (GiB):", ram_value(ram, None, "sys_swap_used"), "free: swap used by all processes (zram)"),
        ("RAM measured:", s["ram_when"], None),
    ]


def write_summary_xlsx(path, title, header_rows, results):
    global _XLSX_WARNED
    try:
        from openpyxl import Workbook
        from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    except ImportError:
        if not _XLSX_WARNED:
            log("   [WARN] openpyxl is not installed, so no Excel summary (pip install openpyxl)")
            _XLSX_WARNED = True
        return False
    font = Font(name="Arial", size=11)
    bold = Font(name="Arial", size=11, bold=True)
    head_font = Font(name="Arial", size=11, bold=True, color="FFFFFF")
    head_fill = PatternFill("solid", start_color="3D6B52")
    stripe = PatternFill("solid", start_color="F3F5F7")
    thin = Side(style="thin", color="3D6B52")
    wb = Workbook()
    ws = wb.active
    ws.title = "Summary"
    ws.cell(1, 1, title).font = Font(name="Arial", size=13, bold=True)
    row = 3
    for label, value, note in header_rows:
        ws.cell(row, 1, label).font = bold
        c = ws.cell(row, 2, "" if value is None else value)
        c.font = font
        if label != "RAM measured:":
            c.alignment = Alignment(horizontal="right")
        if note:
            ws.cell(row, 3, note).font = font
        row += 1
    row += 1
    columns = ["Run Count", "Recall", "nDCG", "QPS", "Latency (p99) in s", "Latency (p95) in s"]
    top = row
    for col, name in enumerate(columns, start=1):
        c = ws.cell(row, col, name)
        c.font, c.fill = head_font, head_fill
    row += 1
    previous_round = None
    for n, r in enumerate(results):
        if previous_round is not None and r["round"] != previous_round:
            ws.cell(row, 1, "SUDO REBOOT").font = Font(name="Arial", size=12, bold=True)
            row += 1
        for col, value in enumerate([r["run_count"], r["recall"], r["ndcg"], r["qps"], r["serial_p99"],
                                     r["serial_p95"]], start=1):
            c = ws.cell(row, col, value)
            c.font = font
            if n % 2:
                c.fill = stripe
        previous_round = r["round"]
        row += 1
    for rr in range(top, row):
        edge = {"top": thin if rr == top else None, "bottom": thin if rr == row - 1 else None}
        ws.cell(rr, 1).border = Border(left=thin, **edge)
        ws.cell(rr, len(columns)).border = Border(right=thin, **edge)
        for col in range(2, len(columns)):
            ws.cell(rr, col).border = Border(**edge)
    ws.column_dimensions["A"].width = 42
    for letter in "BCDEF":
        ws.column_dimensions[letter].width = 20
    ws.column_dimensions["C"].width = 30
    ds = wb.create_sheet("Per-search details")
    detail = ["Run Count", "Round", "After reboot", "Temp at start (C)", "Max temp during search (C)",
              "Lowest big-core MHz", "Governor", "Concurrent p99 (s)", "Concurrent p95 (s)",
              "Milvus RES after (GiB)", "All Milvus RES after (GiB)", "Board available after (GiB)",
              "Swap used after (GiB)", "Milvus swap after (GiB)"]
    for col, name in enumerate(detail, start=1):
        c = ds.cell(1, col, name)
        c.font, c.fill = head_font, head_fill
        ds.column_dimensions[c.column_letter].width = max(14, len(name) + 2)
    for i, r in enumerate(results, start=2):
        for col, value in enumerate([r["run_count"], r["round"], "yes" if r["round"] > 1 else "no",
                                     r["temp_start"], r["temp_max"], r["min_big_mhz"], r["governor"],
                                     r["conc_p99"], r["conc_p95"], r["node_res_after"], r["total_res_after"],
                                     r["available_after"], r["swap_after"],
                                     r.get("node_swap_after")], start=1):
            ds.cell(i, col, value).font = font
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp.xlsx"
    wb.save(tmp)
    os.replace(tmp, path)
    return True


# ============================================================
# BENCHMARK RUNNER
# ============================================================
def results_dir():
    if RESULTS_DIR:
        return RESULTS_DIR
    from vectordb_bench import config
    return str(config.RESULTS_LOCAL_DIR)


def build_command(load, label):
    cmd = ["vectordbbench"] + index_command_args() + [
        "--uri", MILVUS_URI,
        "--collection-name", COLLECTION_NAME,
        "--vector-dtype", VECTOR_DTYPE,
    ]
    if INT8_MAX_ABS is not None:
        cmd += ["--int8-max-abs", str(INT8_MAX_ABS)]
    if CASE_TYPE:
        cmd += ["--case-type", CASE_TYPE]
    else:
        cmd += ["--case-type", "PerformanceCustomDataset",
                "--custom-case-name", CUSTOM_CASE_NAME,
                "--custom-dataset-name", DATASET_NAME,
                "--custom-dataset-dir", DATASET_NAME,
                "--custom-dataset-size", str(DATASET_SIZE),
                "--custom-dataset-dim", str(DATASET_DIM),
                "--custom-dataset-metric-type", "COSINE",
                "--custom-dataset-file-count", "1",
                "--custom-dataset-with-gt",
                "--custom-case-load-timeout", str(LOAD_TIMEOUT),
                "--custom-case-optimize-timeout", str(OPTIMIZE_TIMEOUT)]
    cmd += ["--k", str(K),
            "--num-concurrency", str(CONCURRENCY),
            "--concurrency-duration", str(CONCURRENCY_DURATION),
            "--concurrency-timeout", "3600",
            "--task-label", label]
    if DB_LABEL:
        cmd += ["--db-label", DB_LABEL]
    if load:
        cmd += ["--drop-old", "--load", "--skip-search-serial", "--skip-search-concurrent"]
    else:
        cmd += ["--skip-drop-old", "--skip-load", "--search-serial", "--search-concurrent"]
    return cmd


def _pump(stream):
    for raw in iter(stream.readline, b""):
        _emit(raw.decode("utf-8", "replace"))
    stream.close()


def run_stage(name, load, temp_interval, label, disk_samples=None):
    """Runs one VectorDBBench stage. With a disk_samples list, the disk usage (df used bytes) is sampled every
    DISK_SAMPLE_INTERVAL_LOAD seconds into it, to find the peak during a load."""
    rdir = results_dir()
    pattern = os.path.join(rdir, "**", "*.json")
    before = set(glob.glob(pattern, recursive=True))
    env = {**os.environ, "NUM_PER_BATCH": str(NUM_PER_BATCH), "DATASET_LOCAL_DIR": DATASET_LOCAL_DIR,
           "PYTHONUNBUFFERED": "1"}
    samples = []
    proc = subprocess.Popen(build_command(load, label), env=env, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT)
    pump = threading.Thread(target=_pump, args=(proc.stdout,), daemon=True)
    pump.start()
    next_sample = time.time() + temp_interval if temp_interval else None
    next_disk = time.time() + DISK_SAMPLE_INTERVAL_LOAD if disk_samples is not None else None
    while proc.poll() is None:
        time.sleep(1)
        if next_disk is not None and time.time() >= next_disk:
            used = disk_used_bytes()
            if used is not None:
                disk_samples.append(used)
            next_disk = time.time() + DISK_SAMPLE_INTERVAL_LOAD
        if next_sample is not None and time.time() >= next_sample:
            t = try_measure(measure_temp, "temperature")
            if t is not None:
                samples.append(t)
                log(f"   [{name}] {describe_temp(t)}")
            if disk_samples:
                log(f"   [{name}] disk used now {gib(disk_samples[-1])} GiB, peak so far {gib(max(disk_samples))} GiB")
            next_sample = time.time() + temp_interval
    pump.join(timeout=30)
    if proc.returncode != 0:
        fatal(f"vectordbbench {name} run exited with code {proc.returncode}; stopping")
    time.sleep(2)
    new_files = set(glob.glob(pattern, recursive=True)) - before
    if not new_files:
        log(f"   [WARN] no new result file in {rdir} after the {name} run")
        return {}, samples
    result_file = max(new_files, key=os.path.getmtime)
    log(f"   [FILE] {result_file}")
    with open(result_file) as f:
        return json.load(f)["results"][0]["metrics"], samples


def first(value):
    if isinstance(value, list):
        return value[0] if value else None
    return value


def append_csv(row):
    rows, fields = [], []
    if os.path.exists(OUTPUT_CSV):
        with open(OUTPUT_CSV, newline="") as f:
            reader = csv.DictReader(f)
            fields = list(reader.fieldnames or [])
            rows = list(reader)
    for key in row:
        if key not in fields:
            fields.append(key)
    rows.append(row)
    tmp = OUTPUT_CSV + ".tmp"
    with open(tmp, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields, restval="", extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp, OUTPUT_CSV)


def next_run_number(prefix):
    pattern = re.compile(rf"^{re.escape(prefix)}_run(\d+)$")
    names = []
    if os.path.exists(OUTPUT_CSV):
        try:
            with open(OUTPUT_CSV, newline="") as f:
                names += [row.get("task_label") or "" for row in csv.DictReader(f)]
        except Exception:  # noqa: BLE001
            pass
    for folder, ext in ((SUMMARY_XLSX_DIR, ".xlsx"), (os.path.expanduser(LOG_DIR), ".log")):
        names += [os.path.basename(p)[: -len(ext)] for p in glob.glob(os.path.join(folder, f"*{ext}"))]
    numbers = [int(m.group(1)) for m in (pattern.match(n) for n in names) if m]
    return max(numbers, default=0) + 1


# ============================================================
# MAIN
# ============================================================
def parse_args(argv):
    p = argparse.ArgumentParser(description="Milvus benchmark with RAM + temperature recording (see the top of "
                                            "this file).", formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--size", default=DEFAULT_SIZE, help="500K, 1M, 2M ... 10M (default %(default)s)")
    p.add_argument("--vector-dtype", default=DEFAULT_DTYPE, type=str.lower, choices=sorted(VECTOR_DTYPES),
                   help="vector type stored in Milvus (default %(default)s)")
    p.add_argument("--int8-max-abs", type=float, help="with --vector-dtype int8: VectorDBBench's int8_max_abs")
    p.add_argument("--k", type=int, default=DEFAULT_K, help="top-k (default %(default)s)")
    p.add_argument("--ef-search", type=int, default=DEFAULT_EF_SEARCH, help="HNSW ef at search time (default %(default)s)")
    g = p.add_argument_group("index (see the top of this file)")
    g.add_argument("--index", default=DEFAULT_INDEX, type=str.lower, choices=list(INDEX_TYPES),
                   help="Milvus index (default %(default)s)")
    g.add_argument("--sq-type", default=DEFAULT_SQ_TYPE, type=str.upper, choices=SQ_TYPES,
                   help="hnsw_sq: scalar quantizer (default %(default)s)")
    g.add_argument("--pq-m", type=int, default=DEFAULT_PQ_M,
                   help="hnsw_pq: PQ sub-vectors, must divide the dimension (default %(default)s)")
    g.add_argument("--pq-nbits", type=int, default=DEFAULT_PQ_NBITS, help="hnsw_pq / hnsw_prq: bits per code "
                   "(default %(default)s)")
    g.add_argument("--prq-nrq", type=int, default=DEFAULT_PRQ_NRQ, help="hnsw_prq: residual quantizers "
                   "(default %(default)s)")
    g.add_argument("--ivf-lists", type=int, default=DEFAULT_IVF_LISTS, help="IVF indexes: nlist (default %(default)s)")
    g.add_argument("--ivf-probes", type=int, default=DEFAULT_IVF_PROBES, help="IVF indexes: nprobe (default %(default)s)")
    g.add_argument("--rbq-bits-query", type=int, default=DEFAULT_RBQ_BITS_QUERY,
                   help="ivf_rabitq: query quantization bits, 0-8, 0 = off (default %(default)s)")
    g.add_argument("--refine", type=lambda v: "none" if v.lower() == "none" else v.upper(), choices=REFINE_TYPES,
                   help="hnsw_sq / hnsw_pq / hnsw_prq / ivf_rabitq: refine data type, or none "
                        f"(default per index: {', '.join(f'{k} {v}' for k, v in DEFAULT_REFINE.items())})")
    g.add_argument("--refine-k", type=float, default=DEFAULT_REFINE_K,
                   help="with refine: re-rank refine_k x k candidates (default %(default)s)")
    g.add_argument("--search-list", type=int, default=DEFAULT_SEARCH_LIST,
                   help="diskann: search list size, >= k (default %(default)s)")
    p.add_argument("--search-only", action="store_true", help="collection already loaded: only search")
    p.add_argument("--searches", type=int, default=SEARCHES_PER_ROUND, help="searches per round (default 5)")
    p.add_argument("--reboots", type=int, default=0,
                   help="after each round: docker compose down, reboot the server, docker compose up -d, then "
                        "another round (default 0)")
    p.add_argument("--collection", help="collection name (default VectorDBBench<dim>D<size><F32|F16|Bf16|Int8>)")
    p.add_argument("--dataset", help="custom dataset name (500K, 1M and 10M use built-in datasets unless given)")
    p.add_argument("--db-label", help="VectorDBBench --db-label (optional)")
    p.add_argument("--label", help="task label (default milvus_<size>_<dtype>_k<k>[_search-only]_run<N>)")
    p.add_argument("--log", help="log file (default ~/benchmark_logs/<label>.log)")
    p.add_argument("--no-log-file", action="store_true")
    p.add_argument("--force", action="store_true", help="--search-only: search even if the row count differs")
    p.add_argument("--check", action="store_true", help="only check that everything this run needs works")
    return p.parse_args(argv)


def apply_settings(args):
    global CASE_TYPE, DATASET_DIM, DATASET_DIR, DATASET_NAME, DATASET_SIZE, CUSTOM_CASE_NAME
    global COLLECTION_NAME, VECTOR_DTYPE, INT8_MAX_ABS, K, EF_SEARCH, TASK_LABEL, DB_LABEL
    global INDEX, SQ_TYPE, PQ_M, PQ_NBITS, PRQ_NRQ, IVF_LISTS, IVF_PROBES, RBQ_BITS_QUERY, REFINE, REFINE_K, SEARCH_LIST
    INDEX, SQ_TYPE, PQ_M, PQ_NBITS, PRQ_NRQ = args.index, args.sq_type, args.pq_m, args.pq_nbits, args.prq_nrq
    IVF_LISTS, IVF_PROBES, RBQ_BITS_QUERY = args.ivf_lists, args.ivf_probes, args.rbq_bits_query
    REFINE_K, SEARCH_LIST = args.refine_k, args.search_list
    if args.refine is not None and INDEX not in REFINE_INDEXES:
        sys.exit(f"--refine only applies to {', '.join(REFINE_INDEXES)}")
    REFINE = args.refine if args.refine is not None else DEFAULT_REFINE.get(INDEX, "none")
    if INDEX in IVF_INDEXES and not 1 <= IVF_PROBES <= IVF_LISTS:
        sys.exit("--ivf-probes must be between 1 and --ivf-lists")
    if INDEX == "ivf_rabitq" and not 0 <= RBQ_BITS_QUERY <= 8:
        sys.exit("--rbq-bits-query must be 0-8")
    if INDEX == "hnsw_pq" and CUSTOM_DIM % PQ_M:
        sys.exit(f"--pq-m must divide the dimension {CUSTOM_DIM}")
    if INDEX in REFINE_INDEXES and REFINE != "none" and REFINE_K < 1:
        sys.exit("--refine-k must be at least 1")
    m = re.fullmatch(r"(\d+)\s*([KkMm])", args.size.strip())
    if not m:
        sys.exit(f"--size must look like 500K, 1M or 4M (got {args.size!r})")
    number, unit = int(m.group(1)), m.group(2).upper()
    tag = f"{number}{unit}"
    if args.k < 1 or args.searches < 1 or args.reboots < 0:
        sys.exit("--k and --searches must be at least 1, --reboots at least 0")
    if args.int8_max_abs is not None and args.vector_dtype != "int8":
        sys.exit("--int8-max-abs only applies to --vector-dtype int8")
    DATASET_SIZE = number * (1_000 if unit == "K" else 1_000_000)
    VECTOR_DTYPE, INT8_MAX_ABS = args.vector_dtype, args.int8_max_abs
    K, EF_SEARCH, DB_LABEL = args.k, args.ef_search, args.db_label
    builtin = BUILTIN_CASES.get(tag) if not args.dataset else None
    if builtin:
        CASE_TYPE, DATASET_DIM, DATASET_DIR = builtin["case_type"], builtin["dim"], builtin["dataset_dir"]
        DATASET_NAME = os.path.basename(DATASET_DIR)
    else:
        CASE_TYPE, DATASET_DIM, DATASET_DIR = None, CUSTOM_DIM, None
        DATASET_NAME = args.dataset or f"custom_768d_{tag.lower()}"
    CUSTOM_CASE_NAME = f"Custom {DATASET_DIM}D {tag}"
    if INDEX == "diskann" and SEARCH_LIST < K:
        sys.exit(f"--search-list ({SEARCH_LIST}) must be at least --k ({K})")
    collection_tag, label_tag = index_tags()
    COLLECTION_NAME = args.collection or (f"VectorDBBench{DATASET_DIM}D{tag}{VECTOR_DTYPES[VECTOR_DTYPE][0]}"
                                          f"{collection_tag}")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", COLLECTION_NAME):
        sys.exit(f"invalid Milvus collection name {COLLECTION_NAME!r}: letters, digits and _, not starting with a digit")
    if args.label:
        TASK_LABEL = args.label
    else:
        prefix = (f"milvus_{tag}_{VECTOR_DTYPE}" + (f"_{label_tag}" if label_tag else "")
                  + (f"_seg{merge_target_mb()}" if merge_target_mb() else "") + f"_k{K}"
                  + ("_search-only" if args.search_only else ""))
        TASK_LABEL = f"{prefix}_run{next_run_number(prefix)}"


def run_checks(args):
    log(f"Checking Milvus setup for {COLLECTION_NAME} (dataset {DATASET_NAME}, {DATASET_SIZE:,} x {DATASET_DIM}D, "
        f"vector dtype {VECTOR_DTYPE}, index {index_desc()}, k={K})")
    log("VectorDBBench search command: " + " ".join(build_command(load=False, label=TASK_LABEL)))
    log("Containers:")
    check_containers()
    if INDEX == "diskann":
        log("DISKANN setup (Milvus config):")
        check_diskann_setup()
    log(f"Milvus health (http://{MILVUS_HOST}:{MILVUS_HEALTH_PORT}/healthz): {'OK' if milvus_ready() else 'NOT OK'}")
    try:
        import pymilvus
        log(f"pymilvus {getattr(pymilvus, '__version__', '?')} installed")
    except ImportError:
        log("[PROBLEM] pymilvus is not installed in this venv (pip install pymilvus)")
    log("Collections:")
    check_other_collections()
    count, note = collection_rows()
    log(f"   {COLLECTION_NAME}: " + (f"{count:,} rows (expected {DATASET_SIZE:,}), {note}" if count is not None
                                     else f"{note} (fine for a load run; needed for --search-only)"))
    if count is not None:
        log(f"   index (indexed rows, total rows, state, type): {index_progress()}")
    log("RAM:")
    try:
        log("   " + describe_ram(measure_ram()))
    except Exception as e:  # noqa: BLE001
        log(f"   [PROBLEM] {e}")
    log("Temperature:")
    try:
        log("   " + describe_temp(measure_temp()))
    except Exception as e:  # noqa: BLE001
        log(f"   [PROBLEM] {e}")
    log("Dataset and ground truth:")
    check_dataset(fail=False)
    log("Data dir:")
    h, g, path = data_dir_size()
    log(f"   {path}: {h} ({g} GiB)")
    log("Server disk:")
    check_disk_space()
    log("Restart setup (needed for --reboots):")
    check_restart_setup(fail=False)
    if INDEX in HNSW_INDEXES and EF_SEARCH < K:
        log(f"[PROBLEM] ef {EF_SEARCH} < k {K}")
    try:
        import openpyxl  # noqa: F401
        log(f"Excel summary: openpyxl installed; summaries go to {SUMMARY_XLSX_DIR}")
    except ImportError:
        log("Excel summary: [PROBLEM] openpyxl is not installed (pip install openpyxl)")
    log("Check finished.")


def main():
    global _LOG_FH
    args = parse_args(sys.argv[1:])
    apply_settings(args)
    sys.stdout.reconfigure(line_buffering=True)
    sys.stderr.reconfigure(line_buffering=True)
    if args.check:
        run_checks(args)
        return

    log_path = None
    if not args.no_log_file:
        log_path = os.path.expanduser(args.log or os.path.join(LOG_DIR, f"{TASK_LABEL}.log"))
        os.makedirs(os.path.dirname(log_path) or ".", exist_ok=True)
        _LOG_FH = open(log_path, "a", encoding="utf-8")

    mode = "search-only" if args.search_only else "load+search"
    rounds = 1 + args.reboots
    started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    log("=" * 70)
    log(f"Run {TASK_LABEL}: Milvus {mode} | {COLLECTION_NAME} ({DATASET_SIZE:,} x {DATASET_DIM}D, dataset "
        f"{DATASET_NAME}, case {CASE_TYPE or 'PerformanceCustomDataset'}) | vector dtype {VECTOR_DTYPE} | "
        f"{index_desc()} | k={K} | {args.searches} searches x {rounds} round(s)"
        f"{', server restart between rounds' if args.reboots else ''}")
    log(f"Server {MILVUS_URI} | CSV {OUTPUT_CSV} | log {log_path or '(terminal only)'}")

    log("Pre-flight checks")
    check_containers()
    if INDEX == "diskann":
        check_diskann_setup()
    if not milvus_ready():
        fatal(f"Milvus is not up at http://{MILVUS_HOST}:{MILVUS_HEALTH_PORT}/healthz; start it first "
              f"(cd {MILVUS_COMPOSE_DIR} && {MILVUS_COMPOSE_CMD} up -d)")
    check_dataset(fail=True)
    check_other_collections()
    if args.reboots:
        check_restart_setup(fail=True)
    if args.search_only:
        check_collection_for_search(fail=True, force=args.force)
    else:
        log(f"   loading drops any existing {COLLECTION_NAME} first (--drop-old)")
        check_disk_space()

    summary = {"load_duration": None, "load_into_memory_s": None, "dir_h": None, "dir_gib": None,
               "dir_path": None, "ram": None, "ram_when": None, "xlsx_written": False,
               "disk_before_gib": None, "disk_peak_increase_gib": None}
    if args.search_only:
        summary["load_into_memory_s"] = ensure_loaded()

    log("[0] RAM and temperature at start")
    ram_start = measure_ram()
    temp_start = measure_temp()
    log("   " + describe_ram(ram_start))
    log("   " + describe_temp(temp_start))

    base = {
        "started": started, "task_label": TASK_LABEL, "db": "milvus", "mode": mode, "collection": COLLECTION_NAME,
        "dataset": DATASET_NAME, "case_type": CASE_TYPE or "PerformanceCustomDataset", "size": DATASET_SIZE,
        "dim": DATASET_DIM, "vector_dtype": VECTOR_DTYPE, "int8_max_abs": INT8_MAX_ABS,
        "index": INDEX_TYPES[INDEX][1], "index_settings": index_desc(),
        "m": M if INDEX in HNSW_INDEXES else None,
        "ef_construction": EF_CONSTRUCTION if INDEX in HNSW_INDEXES else None,
        "ef_search": EF_SEARCH if INDEX in HNSW_INDEXES else None,
        "sq_type": SQ_TYPE if INDEX == "hnsw_sq" else None,
        "pq_m": PQ_M if INDEX == "hnsw_pq" else (32 if INDEX == "hnsw_prq" else None),
        "pq_nbits": PQ_NBITS if INDEX in ("hnsw_pq", "hnsw_prq") else None,
        "prq_nrq": PRQ_NRQ if INDEX == "hnsw_prq" else None,
        "ivf_lists": IVF_LISTS if INDEX in IVF_INDEXES else None,
        "ivf_probes": IVF_PROBES if INDEX in IVF_INDEXES else None,
        "rbq_bits_query": RBQ_BITS_QUERY if INDEX == "ivf_rabitq" else None,
        "refine": REFINE if INDEX in REFINE_INDEXES else None,
        "refine_k": REFINE_K if INDEX in REFINE_INDEXES and REFINE != "none" else None,
        "search_list": SEARCH_LIST if INDEX == "diskann" else None,
        "force_merge_target_mb": merge_target_mb(),
        "k": K, "concurrency": CONCURRENCY,
        "searches_per_round": args.searches, "reboots": args.reboots,
        "load_into_memory_s": summary["load_into_memory_s"],
        **ram_columns("before_load" if not args.search_only else "at_start", ram_start),
        "temp_at_start_c": temp_value(temp_start), "governor_at_start": temp_start["governor"],
        "cooldown_threshold_c": COOLDOWN_THRESHOLD_C, "log_file": log_path,
    }

    xlsx_path = os.path.join(SUMMARY_XLSX_DIR, f"{TASK_LABEL}.xlsx")
    results = []

    def save_summary():
        title = (f"Milvus {COLLECTION_NAME} ({DATASET_SIZE:,} x {DATASET_DIM}D, {VECTOR_DTYPE}) | {index_desc()}, "
                 f"k={K}, concurrency={CONCURRENCY} | {mode} | {TASK_LABEL} | {started}")
        try:
            summary["xlsx_written"] = write_summary_xlsx(xlsx_path, title, summary_header_rows(summary), results)
        except Exception as e:  # noqa: BLE001
            log(f"   [WARN] could not write the Excel summary: {e}")

    if args.search_only:
        # the collection is loaded in memory now (Milvus only searches loaded collections): measure before searching
        summary["dir_h"], summary["dir_gib"], summary["dir_path"] = data_dir_size()
        summary.update(ram=ram_start, ram_when="collection loaded in memory, before the first search")
        save_summary()
    else:
        log(f"[1] Loading {DATASET_SIZE:,} vectors into {COLLECTION_NAME} (insert, index, load; no search)")
        disk_before = disk_used_bytes()
        disk_samples = [] if disk_before is None else [disk_before]
        load_metrics, load_samples = run_stage("load", True, TEMP_SAMPLE_INTERVAL_LOAD, f"{TASK_LABEL}_load",
                                               disk_samples=disk_samples)
        log(f"   load_duration (insert + optimize) = {load_metrics.get('load_duration')} s")
        if not load_metrics.get("load_duration"):
            log("   Milvus containers and kernel out-of-memory messages:")
            log_block(milvus_container_state())
            fatal("VectorDBBench's load failed (no load duration; see its errors above). If Milvus crashed during "
                  "the index build, the lines above show it (exit 137 / oom_killed=true = out of memory)")
        after = disk_used_bytes()
        if after is not None:
            disk_samples.append(after)
        if disk_before is not None:
            summary["disk_before_gib"] = gib(disk_before)
            summary["disk_peak_increase_gib"] = gib(max(disk_samples) - disk_before)
            log(f"   disk used before load {gib(disk_before)} GiB, peak during load {gib(max(disk_samples))} GiB "
                f"(+{summary['disk_peak_increase_gib']} GiB), right after load {gib(after)} GiB")
        temp_load_end = try_measure(measure_temp, "temperature")
        log("   temperature at end of load: " + describe_temp(temp_load_end))
        count, note = collection_rows()
        log(f"   {COLLECTION_NAME} after load: " + (f"{count:,} rows, {note}" if count is not None else note))
        log(f"   index (indexed rows, total rows, state, type): {index_progress()}")
        ensure_loaded()
        log("[2] Waiting for Milvus's RAM to settle after load")
        ram_after_load, settle_seconds, settled = wait_for_ram_to_settle()
        log("   " + describe_ram(ram_after_load))
        temp_after_settle = try_measure(measure_temp, "temperature")
        summary["load_duration"] = load_metrics.get("load_duration")
        summary["dir_h"], summary["dir_gib"], summary["dir_path"] = data_dir_size()
        summary.update(ram=ram_after_load, ram_when="after load (indexed and loaded), before search")
        log(f"   data dir: {summary['dir_path']} {summary['dir_h']} ({summary['dir_gib']} GiB)")
        save_summary()
        load_max_temp, load_min_big = summarize_temps(load_samples)
        base.update({
            "load_duration_s": load_metrics.get("load_duration"), "rows_after_load": count,
            "disk_used_before_load_gib": summary["disk_before_gib"],
            "disk_peak_increase_load_gib": summary["disk_peak_increase_gib"],
            "data_dir_after_load_gib": summary["dir_gib"],
            **ram_columns("after_load", ram_after_load), "ram_settled": settled, "settle_wait_s": settle_seconds,
            "load_max_temp_c": load_max_temp, "load_min_bigcore_mhz": load_min_big,
            "temp_load_end_c": temp_value(temp_load_end), "temp_after_ram_settle_c": temp_value(temp_after_settle),
        })

    qps_by_round, search_overall = {}, 0
    for rnd in range(1, rounds + 1):
        restart_seconds = reload_seconds = None
        if rnd > 1:
            log("=" * 70)
            log(f"[R] Round {rnd}/{rounds}: restarting ({MILVUS_COMPOSE_CMD} down, sudo reboot, "
                f"{MILVUS_COMPOSE_CMD} up -d)")
            restart_seconds, reload_seconds = restart_server()
            count, note = collection_rows()
            log(f"   restart took {restart_seconds}s (collection load {reload_seconds}s); {COLLECTION_NAME}: "
                + (f"{count:,} rows, {note}" if count is not None else note))
        log(f"[round {rnd}/{rounds}] state at round start")
        ram_round = try_measure(measure_ram, "Milvus RAM")
        temp_round = try_measure(measure_temp, "temperature")
        log("   " + describe_ram(ram_round))
        log("   " + describe_temp(temp_round))
        log_server_activity()
        round_columns = {"round": rnd, "after_reboot": rnd > 1, "restart_s": restart_seconds,
                         "reload_after_restart_s": reload_seconds,
                         **ram_columns("round_start", ram_round), "temp_round_start_c": temp_value(temp_round),
                         "governor_round_start": temp_round["governor"] if temp_round else None}

        for i in range(1, args.searches + 1):
            search_overall += 1
            tag = f"round {rnd}/{rounds}, search {i}/{args.searches}"
            label = f"{TASK_LABEL}_r{rnd}_s{i}"
            if i == 1 or COOLDOWN_BEFORE_EACH_SEARCH:
                log(f"[3] {tag}: cool-down check (threshold {COOLDOWN_THRESHOLD_C}C)")
                temp_search_start, cooldown_seconds, cooled = cool_down()
            else:
                temp_search_start = try_measure(measure_temp, "temperature")
                cooldown_seconds, cooled = 0, None
            log(f"[4] {tag}: search (serial + concurrent), k={K}, task label {label}")
            metrics, samples = run_stage(f"r{rnd}s{i}", False, TEMP_SAMPLE_INTERVAL_SEARCH, label)
            log(f"   {tag}: recall={metrics.get('recall')} qps={metrics.get('qps')} "
                f"serial_p99={metrics.get('serial_latency_p99')}")
            log(f"[5] {tag}: RAM and temperature after search")
            ram_after = try_measure(measure_ram, "Milvus RAM")
            temp_after = try_measure(measure_temp, "temperature")
            log("   " + describe_ram(ram_after))
            log("   " + describe_temp(temp_after))
            max_temp, min_big = summarize_temps(samples)
            row = {**base, **round_columns, "search_run": i, "search_overall": search_overall,
                   "search_task_label": label, "cooldown_wait_s": cooldown_seconds, "cooled_below_threshold": cooled,
                   "temp_search_start_c": temp_value(temp_search_start),
                   "governor_search_start": temp_search_start["governor"] if temp_search_start else None,
                   "search_max_temp_c": max_temp, "search_min_bigcore_mhz": min_big,
                   "temp_after_search_c": temp_value(temp_after),
                   "recall": metrics.get("recall"), "ndcg": metrics.get("ndcg"), "qps": metrics.get("qps"),
                   "serial_latency_p99": metrics.get("serial_latency_p99"),
                   "serial_latency_p95": metrics.get("serial_latency_p95"),
                   "conc_latency_p99": first(metrics.get("conc_latency_p99_list")),
                   "conc_latency_p95": first(metrics.get("conc_latency_p95_list")),
                   "conc_latency_avg": first(metrics.get("conc_latency_avg_list")),
                   **ram_columns("after_search", ram_after),
                   "data_dir_size": summary["dir_h"], "data_dir_gib": summary["dir_gib"],
                   "summary_ram_measured": summary["ram_when"]}
            append_csv(row)
            results.append({
                "run_count": search_overall, "round": rnd, "recall": metrics.get("recall"),
                "ndcg": metrics.get("ndcg"), "qps": metrics.get("qps"),
                "serial_p99": metrics.get("serial_latency_p99"), "serial_p95": metrics.get("serial_latency_p95"),
                "conc_p99": first(metrics.get("conc_latency_p99_list")),
                "conc_p95": first(metrics.get("conc_latency_p95_list")),
                "temp_start": temp_value(temp_search_start), "temp_max": max_temp, "min_big_mhz": min_big,
                "governor": temp_search_start["governor"] if temp_search_start else None,
                "node_res_after": ram_value(ram_after, "node", "res"),
                "total_res_after": ram_value(ram_after, "total", "res"),
                "available_after": ram_value(ram_after, None, "sys_available"),
                "swap_after": ram_value(ram_after, None, "sys_swap_used"),
                "node_swap_after": ram_value(ram_after, "node", "swap"),
            })
            save_summary()
            log(f"   {tag}: saved to {OUTPUT_CSV}")
            if metrics.get("qps") is not None:
                qps_by_round.setdefault(rnd, []).append(metrics["qps"])

    log("=" * 70)
    log(f"Done: {TASK_LABEL} (Milvus {mode}, {COLLECTION_NAME}, vector dtype {VECTOR_DTYPE}, {index_desc()}, k={K})")
    if summary["ram"]:
        log(f"RAM ({summary['ram_when']}): " + describe_ram(summary["ram"]))
    for rnd, qps in qps_by_round.items():
        when = "after reboot" if rnd > 1 else ("after load" if not args.search_only else "first round")
        log(f"Round {rnd} ({when}): QPS " + ", ".join(f"{q:.1f}" for q in qps)
            + f" | median {statistics.median(qps):.1f}, min {min(qps):.1f}, max {max(qps):.1f}")
    log(f"CSV: {OUTPUT_CSV}")
    log(f"Excel summary: {xlsx_path}" if summary["xlsx_written"] else "Excel summary: NOT written (pip install openpyxl)")
    if log_path:
        log(f"Log: {log_path}")


if __name__ == "__main__":
    main()