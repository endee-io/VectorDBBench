#!/usr/bin/env python3
"""Hybrid benchmark on BEIR MS MARCO (8,841,823 passages, 384-D; 6,980 labelled dev queries) - same method as the
Quora run (hybrid_quora.py), sparse mode pymilvus_bm25, Endee / Milvus / Qdrant / Vespa (Redis skipped: exact sparse scan).
All collections are KEPT. Each pass is checked: no failed queries, else status FAILED (the run continues).

Per DB (only the DB under test runs, started fresh):
  footprint baseline -> LOAD once (index + wait until fully built) -> footprint after_load
  -> SEARCH passes on the same collection: top_k 10 x2, top_k 30 x2   (Qdrant: REST x2 + gRPC x2 per top_k)
  -> footprint after_search -> delete collection (Endee: kept, as in the dense runs) -> stop DB.
Each search pass = python -m src.main --skip-indexing: serial pass over all 15,000 queries (latency p99),
QPS run at concurrency 16 for 30 s, validation (ndcg@k / recall@k vs BEIR qrels, test split).
Resumable: steps already marked ok in passes.csv are skipped when re-run with the same RUN_DIR.

usage: hybrid_quora.py RUN_DIR [--only db1,db2] [--dry-run]
"""
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.normpath(_os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "../engine")))
import cfg  # noqa: E402  (settings from config.sh)
import argparse
import csv
import datetime as dt
import json
import os
import threading
import shlex
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(f"{cfg.HYBRID_DIR}")
PY = str(REPO / "index-env/bin/python")
HERE = Path(__file__).resolve().parent
HOST = f"{cfg.DB_HOST}"
SSH = ["ssh", "-n", "-o", "BatchMode=yes", cfg.SSH_TARGET]
NDD_START = (f"cd {cfg.NDD_DIR} && ulimit -n 5000; NDD_DATA_DIR={cfg.NDD_DIR}/data NDD_NUM_PARALLEL_INSERTS=8 "
             f"NDD_SERVER_PORT=8080 NDD_ROOT_TOKEN={cfg.ENDEE_ROOT_TOKEN} ./build/ndd")
# HQ_DATASET=beir_scifact runs the same plan on scifact (quick check; collections get prefix hs_ instead of hq_)
DATASET = os.environ.get("HQ_DATASET", "beir_msmarco")      # HQ_DATASET=beir_scifact: quick end-to-end check
HF_ID = {"beir_msmarco": "BeIR/msmarco", "beir_quora": "BeIR/quora", "beir_scifact": "BeIR/scifact"}[DATASET]
PREFIX = {"beir_msmarco": "hm_", "beir_quora": "hq_", "beir_scifact": "hmt_"}[DATASET]
TOP_KS = tuple(int(k) for k in os.environ.get("HQ_TOP_KS", "10,30").split(","))
REPEATS = int(os.environ.get("HQ_REPEATS", "2"))
QPS_DURATION = 30
CONCURRENCY = 16
LOAD_TIMEOUT_S = int(os.environ.get("HQ_LOAD_TIMEOUT_S", 6 * 3600))
SEARCH_TIMEOUT_S = int(os.environ.get("HQ_SEARCH_TIMEOUT_S", 2 * 3600))

COMMON = ["--dataset-name", DATASET, "--sparse-mode", "bm25", "--data-dir", f"{cfg.HYBRID_DATA_DIR}",
          "--concurrency", str(CONCURRENCY), "--qps-duration", str(QPS_DURATION)]
# (db, label, collection, DB flags) - HNSW M=16, ef_construction=128, ef_search=128 everywhere, as in the dense runs
PLAN = [
    ("endee", "int16", "hq_endee_int16",
     ["--vector-token", f"{cfg.ENDEE_TOKEN}", "--base-url", f"http://{HOST}:8080/api/v2",
      "--m", "16", "--ef-con", "128", "--ef-search", "128", "--precision", "int16"]),
    ("milvus", "hnsw_vecfield_fp16", "hq_milvus_hnsw_vecfield_fp16",
     ["--milvus-uri", f"http://{HOST}:19530", "--milvus-sparse-mode", "bm25", "--milvus-index-type", "HNSW",
      "--milvus-hnsw-m", "16", "--milvus-ef-construction", "128", "--milvus-ef-search", "128",
      "--milvus-vector-dtype", "float16"]),
    ("qdrant", "datatype_turbo16", "hq_qdrant_datatype_turbo16",
     ["--host", HOST, "--hnsw-m", "16", "--ef-construction", "128", "--ef-search", "128",
      "--datatype", "turbo16"]),
    ("vespa", "bfloat16", "hq_vespa_bfloat16",
     ["--vespa-url", f"http://{HOST}", "--vespa-query-mode", "rrf",
      "--vespa-ef-construction", "128", "--vespa-ef-search", "128", "--vespa-precision", "bfloat16"]),
    ("redis", "float16", "hq_redis_float16",
     ["--redis-host", HOST, "--redis-password", f"{cfg.REDIS_PASSWORD}", "--redis-query-mode", "rrf",
      "--redis-m", "16", "--redis-ef-construction", "128", "--redis-ef-search", "128",
      "--redis-vector-type", "FLOAT16"]),
]
TEXT = ["--hf-dataset-id", HF_ID, "--cache-dir", str(REPO / "model_cache")]
VESPA_BASE = ["--vespa-url", f"http://{HOST}", "--vespa-ef-construction", "128", "--vespa-ef-search", "128",
              "--vespa-precision", "bfloat16", "--vespa-target-hits-multiplier", "1"]
REDIS_BASE = ["--redis-host", HOST, "--redis-password", f"{cfg.REDIS_PASSWORD}", "--redis-m", "16", "--redis-ef-construction", "128",
              "--redis-ef-search", "128", "--redis-vector-type", "FLOAT16", "--redis-candidate-multiplier", "1"]
# re-run of Vespa and Redis: candidate depth = top_k like the other DBs (multiplier 1), Vespa sparse via
# wand (its sparse index), plus each DB's native BM25 on raw text as a separately labelled variant.
PLAN_RERUN = [
    ("vespa", "bfloat16_wand", "hq_vespa_bfloat16_wand",
     [*VESPA_BASE, "--vespa-query-mode", "rrf", "--vespa-sparse-retrieval", "wand"]),
    ("vespa", "bfloat16_native_bm25_text", "hq_vespa_bfloat16_text",
     [*VESPA_BASE, "--vespa-query-mode", "rrf_bm25_text", "--vespa-rerank-count", "100",
      "--vespa-sparse-retrieval", "scan", *TEXT]),
    ("redis", "float16_exact_sparse", "hq_redis_float16_exact", [*REDIS_BASE, "--redis-query-mode", "rrf"]),
    ("redis", "float16_native_bm25_text", "hq_redis_float16_text",
     [*REDIS_BASE, "--redis-query-mode", "rrf_bm25_text", *TEXT]),
    # Qdrant: RRF k=60 like every other DB (its FusionQuery default was k=2), ids only (no payload fetch)
    ("qdrant", "datatype_turbo16_rrf60", "hq_qdrant_datatype_turbo16_rrf60",
     [*PLAN[2][3], "--qdrant-rrf-k", "60"]),
    # Milvus: sparse index keeps every posting (drop_ratio_build 0; 0.2 drops the smallest 20 % at build time) and the
    # collection is force-merged into one segment like the dense runs
    ("milvus", "hnsw_vecfield_fp16_drop0", "hq_milvus_hnsw_vecfield_fp16_drop0",
     [*PLAN[1][3], "--milvus-drop-ratio-build", "0"]),
]
# FINAL plan: best precision per DB x sparse mode (bm25 = our rank_bm25 files, pymilvus_bm25 = textbook BM25),
# with every fix: Vespa WAND + candidate depth = top_k, Redis candidate depth = top_k, Qdrant RRF k 60, Milvus
# drop_ratio_build 0 + force merge to one segment. Each entry = own collection (Endee: new names, the old ones are kept).
def _final_plan(modes=(("bm25", "bm25"), ("pymilvus_bm25", "pmbm25")), with_redis=True):
    out = []
    for mode, tag in modes:
        sm = ["--sparse-mode", mode]   # overrides COMMON's --sparse-mode bm25 (argparse: last value wins)
        out += [
            ("endee", f"int16_{tag}", f"hq_endee_int16_{tag}", [*PLAN[0][3], *sm]),
            ("milvus", f"hnsw_vecfield_fp16_{tag}", f"hq_milvus_hnsw_vecfield_fp16_{tag}",
             [*PLAN[1][3], "--milvus-sparse-mode", mode, "--milvus-drop-ratio-build", "0", *sm]),
            ("qdrant", f"datatype_turbo16_{tag}", f"hq_qdrant_datatype_turbo16_{tag}", [*PLAN[2][3], "--qdrant-rrf-k", "60", *sm]),
            ("vespa", f"bfloat16_{tag}", f"hq_vespa_bfloat16_{tag}",
             [*VESPA_BASE, "--vespa-query-mode", "rrf", "--vespa-sparse-retrieval", "wand", *sm]),
        ]
        if with_redis:
            out.append(("redis", f"float16_{tag}", f"hq_redis_float16_{tag}", [*REDIS_BASE, "--redis-query-mode", "rrf", *sm]))
    return out


PLAN_FINAL = _final_plan()
PLAN_MSMARCO = _final_plan(modes=(("pymilvus_bm25", "pmbm25"),), with_redis=False)
_SP = {p[0]: p for p in _final_plan(modes=(("splade", "splade"),), with_redis=False)}
PLAN_MSMARCO_SPLADE = [_SP[d] for d in ("vespa", "endee", "qdrant", "milvus")]   # Vespa first (disk), Milvus last
# : same final setup with SPLADE (prithivida/Splade_PP_en_v1) sparse vectors; no Redis (exact-sparse workaround
# would take 10+ h with SPLADE's ~40 terms per document / query)
PLAN_SPLADE = _final_plan(modes=(("splade", "splade"),), with_redis=False)
# Milvus 16-bit check: the recorded Milvus hybrid rows used a FLOAT16 field merged into one 8.8M segment
# (the 10M dense runs showed Milvus 16-bit HNSW degrades on multi-million-row segments). Same flags as the final plan,
# only --milvus-vector-dtype changed (argparse: the last value wins). A = same-day FLOAT16 control, B/C = FLOAT32.
def _mchk(mode, tag, dtype):
    e = [p for p in _final_plan(modes=((mode, tag),), with_redis=False) if p[0] == "milvus"][0]
    lab = e[1].replace("fp16", "fp32") if dtype == "float32" else e[1]
    return ("milvus", lab, "hq_milvus_" + lab, [*e[3], "--milvus-vector-dtype", dtype])
PLAN_MCHK_FP16_PMBM25 = [_mchk("pymilvus_bm25", "pmbm25", "float16")]
PLAN_MCHK_FP32_PMBM25 = [_mchk("pymilvus_bm25", "pmbm25", "float32")]
PLAN_MCHK_FP32_SPLADE = [_mchk("splade", "splade", "float32")]
# Milvus BFLOAT16 (round-to-nearest-even client conversion, see hybrid_benchmarking/src/dbs/milvus/db.py): the same Milvus hybrid entry
# as the recorded FLOAT16 one (same sparse mode, drop_ratio_build 0, force merge) with --milvus-vector-dtype bfloat16 (argparse: the last value wins).
def _mbf16(mode, tag):
    e = [p for p in _final_plan(modes=((mode, tag),), with_redis=False) if p[0] == "milvus"][0]
    lab = e[1].replace("fp16", "bf16")
    return ("milvus", lab, e[2].replace("fp16", "bf16"), [*e[3], "--milvus-vector-dtype", "bfloat16"])
PLAN_MBF16_PMBM25, PLAN_MBF16_SPLADE = [_mbf16("pymilvus_bm25", "pmbm25")], [_mbf16("splade", "splade")]
PLANS = {"best": PLAN, "rerun": PLAN_RERUN, "final": PLAN_FINAL, "splade": PLAN_SPLADE, "msmarco": PLAN_MSMARCO, "msmarco_splade": PLAN_MSMARCO_SPLADE, "mchk_fp16_pmbm25": PLAN_MCHK_FP16_PMBM25, "mchk_fp32_pmbm25": PLAN_MCHK_FP32_PMBM25, "mchk_fp32_splade": PLAN_MCHK_FP32_SPLADE, "mbf16_pmbm25": PLAN_MBF16_PMBM25, "mbf16_splade": PLAN_MBF16_SPLADE}
if PREFIX != "hq_":  # small dataset: Qdrant only HNSW-indexes segments above its threshold (~10 MB) -> lower it
    PLANS = {k: [(db, lab, PREFIX + c[3:], fl + (["--indexing-threshold", "100"] if db == "qdrant" and DATASET == "beir_scifact" else []))
                 for db, lab, c, fl in v] for k, v in PLANS.items()}
KEEP_COLLECTION = {"endee", "milvus", "qdrant", "vespa", "redis"}  # MS MARCO: every collection is kept
DOCKER_DBS = ("qdrant", "milvus", "vespa", "redis")
FIELDS = ["entry", "collection", "db", "label", "step", "top_k", "transport", "rep", "status", "ndcg", "recall", "qps", "p99_ms",
          "indexing_s", "wall_s", "started", "log", "client_cpu_avg_pct", "client_cpu_max_pct"]


class ClientCPU:
    """Samples this client's total CPU use (/proc/stat) once a second while a step runs: shows whether the 16 query
    processes saturate the client (if they do, QPS measures the client, not the DB)."""

    def __init__(self):
        self.samples, self._stop = [], threading.Event()
        self._t = threading.Thread(target=self._run, daemon=True)

    @staticmethod
    def _read():
        v = [int(x) for x in open("/proc/stat").readline().split()[1:]]
        idle = v[3] + v[4]
        return sum(v), idle

    def _run(self):
        tot0, idle0 = self._read()
        while not self._stop.wait(1.0):
            tot, idle = self._read()
            if tot > tot0:
                self.samples.append(100.0 * (1 - (idle - idle0) / (tot - tot0)))
            tot0, idle0 = tot, idle

    def __enter__(self):
        self._t.start()
        return self

    def __exit__(self, *a):
        self._stop.set()
        self._t.join()

    def summary(self):
        if not self.samples:
            return "", ""
        return round(sum(self.samples) / len(self.samples), 1), round(max(self.samples), 1)


def now():
    return dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


class Run:
    def __init__(self, run_dir: Path, dry: bool):
        self.dir, self.dry = run_dir.resolve(), dry
        self.dir.mkdir(parents=True, exist_ok=True)
        self.log_path, self.passes = self.dir / "run.log", self.dir / "passes.csv"
        self.done = set()
        if self.passes.exists():
            self.done = {(r.get("entry") or r["db"], r["step"], r["top_k"], r["transport"], r["rep"])
                         for r in csv.DictReader(open(self.passes)) if r["status"] == "ok"}

    def log(self, msg):
        line = f"[{now()}] {msg}"
        with open(self.log_path, "a") as f:  # the file first: run.log is the record, the console only a copy
            f.write(line + "\n")
        try:
            print(line, flush=True)
        except Exception:  # closed / broken console must never stop an unattended run
            pass

    def record(self, row):
        new = not self.passes.exists()
        with open(self.passes, "a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
            if new:
                w.writeheader()
            w.writerow(row)


def sh(cmd, timeout=900):
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, stdin=subprocess.DEVNULL)
    return r.returncode, (r.stdout + r.stderr).strip()


def remote(cmd, timeout=900):
    return sh(SSH + [cmd], timeout)


def py(code, timeout=600):
    return sh([PY, "-c", code], timeout)


# ------------------------------------------------------------------ DB lifecycle
def ndd_pid():
    return remote("pgrep -f '^./build/ndd' | head -1")[1].strip()


def stop_ndd(run):
    pid = ndd_pid()
    if pid:
        remote("tmux send-keys -t ndd C-c")
        for _ in range(180):
            if not remote(f"kill -0 {pid} 2>/dev/null && echo up")[1]:
                break
            time.sleep(1)
        if remote(f"kill -0 {pid} 2>/dev/null && echo up")[1]:
            raise RuntimeError(f"ndd pid {pid} did not stop")
    run.log(f"ndd stopped (was pid {pid or 'none'})")


def start_ndd(run):
    remote("tmux has-session -t ndd 2>/dev/null || tmux new-session -d -s ndd")
    remote(f"tmux send-keys -t ndd {shlex.quote(NDD_START)} Enter")
    for _ in range(300):
        if sh(["curl", "-sf", "-m", "3", f"http://{HOST}:8080/api/v2/health"])[0] == 0:
            run.log(f"ndd started (pid {ndd_pid()})")
            return
        time.sleep(1)
    raise RuntimeError("ndd not healthy within 300 s")


def only_db_running(db, run, fresh=False):
    for other in DOCKER_DBS:
        if other != db:
            remote(f"~/db-builds/db.sh stop {other}")
    stop_ndd(run)  # fresh start for every DB; also frees port 8080 for Vespa
    if db == "endee":
        start_ndd(run)
        return
    remote(f"~/db-builds/db.sh stop {db}")
    if fresh and os.environ.get("HQ_NO_WIPE") == "1":
        run.log(f"{db}: NOT wiped (HQ_NO_WIPE=1: other collections on this DB are kept)")
    elif fresh:  # before a new load: remove the container AND its data, so nothing from earlier runs is present
        remote(f"~/db-builds/db.sh wipe {db}", timeout=900)
        if db == "vespa":
            (REPO / "vespa_schema_registry.json").unlink(missing_ok=True)
        run.log(f"{db}: wiped (container + data) before the load")
    rc, out = remote(f"~/db-builds/db.sh start {db}", timeout=1200)
    run.log(f"db.sh start {db}: {out.splitlines()[-1] if out else rc}")
    if "NOT ready" in out:
        # db.sh waits only 2 min; a DB restarting with a large kept collection (HQ_NO_WIPE) can need much longer
        url = {"qdrant": "localhost:6333/readyz", "milvus": "localhost:9091/healthz",
               "vespa": "localhost:19071/state/v1/health"}.get(db)
        wait_s = int(os.environ.get("HQ_READY_WAIT_S", "0"))
        t0 = time.time()
        while url and time.time() - t0 < wait_s and remote(f"curl -sf -m 5 {url}")[0] != 0:
            time.sleep(15)
        if not url or remote(f"curl -sf -m 5 {url}")[0] != 0:
            raise RuntimeError(f"{db} not ready: {out[-300:]}")
        run.log(f"{db}: ready after {int(time.time() - t0) + 120} s (HQ_READY_WAIT_S={wait_s})")


def stop_db(db, run):
    if db == "endee":
        stop_ndd(run)
    else:
        remote(f"~/db-builds/db.sh stop {db}")
        run.log(f"{db} stopped")


# ------------------------------------------------------------------ collections
LIST = {
    "endee": f"from endee import Endee; v=Endee(token='{cfg.ENDEE_TOKEN}'); v.set_base_url('http://H:8080/api/v2');"
             "print('\\n'.join(c['name'] if isinstance(c, dict) else str(c) for c in v.list_collections()))",
    "qdrant": "from qdrant_client import QdrantClient; print('\\n'.join(x.name for x in QdrantClient(host='H')"
              ".get_collections().collections))",
    "milvus": "from pymilvus import MilvusClient; print('\\n'.join(MilvusClient(uri='http://H:19530').list_collections()))",
    "redis": f"import redis; r=redis.Redis(host='H', password='{cfg.REDIS_PASSWORD}');"
             "print('\\n'.join(x.decode() for x in r.execute_command('FT._LIST')))",
}
DELETE = {
    "qdrant": "from qdrant_client import QdrantClient; print(QdrantClient(host='H').delete_collection('N'))",
    "milvus": "from pymilvus import MilvusClient; print(MilvusClient(uri='http://H:19530').drop_collection('N'))",
    "redis": f"import redis; r=redis.Redis(host='H', password='{cfg.REDIS_PASSWORD}'); print(r.ft('N').dropindex(delete_documents=True))",
}


def list_names(db):
    if db == "vespa":
        p = REPO / "vespa_schema_registry.json"
        return list(json.load(open(p))) if p.exists() else []
    rc, out = py(LIST[db].replace("H", HOST))
    if rc:
        raise RuntimeError(f"listing {db} failed: {out[-300:]}")
    return [n for n in out.splitlines() if n.strip()]


def footprint(db, coll, phase, run, entry):
    (run.dir / entry).mkdir(parents=True, exist_ok=True)
    out = run.dir / entry / f"footprint_{phase}.json"
    env_cmd = [PY, str(HERE / "memory.py"), "--db", db, "--phase", "loaded" if phase != "baseline" else "baseline",
               "--out", str(out), "--collection", coll]
    for attempt in (1, 2):
        rc, txt = sh(env_cmd, timeout=900)
        if rc == 0 and out.exists():
            break
        time.sleep(10)
    run.log(f"{db} footprint {phase}: {'ok' if rc == 0 and out.exists() else 'FAILED ' + txt[-200:]}")


# ------------------------------------------------------------------ pipeline steps
def summary_value(text, key):
    import re
    m = re.findall({"indexing_s": r"Indexing time\s*:\s*([\d.]+)", "qps": r"QPS\s*:\s*([\d.]+)",
                    "p99_ms": r"p99 latency\s*:\s*([\d.]+)", "ndcg": r"ndcg@\d+\s*:\s*([\d.]+)",
                    "recall": r"recall@\d+\s*:\s*([\d.]+)"}[key], text)
    return m[-1] if m else ""


def _dedupe_options(args, keys):
    """For single-value options given more than once keep only the LAST occurrence (what argparse would use anyway),
    so the recorded command shows exactly the value that is in effect."""
    last = {k: max(i for i, a in enumerate(args) if a == k) for k in keys if k in args}
    out, i = [], 0
    while i < len(args):
        if args[i] in last and i != last[args[i]]:
            i += 2
            continue
        out.append(args[i])
        i += 1
    return out


def step(run, db, label, coll, flags, kind, top_k="", transport="", rep="", entry=None):
    entry = entry or db
    key = (entry, kind, str(top_k), transport, str(rep))
    if key in run.done:
        run.log(f"{db} {kind} k={top_k} {transport} #{rep}: already done - skipped")
        return True
    tag = kind if kind == "load" else f"search_k{top_k}_{transport}_{rep}"
    results_name = f"{coll}_{tag}"
    cmd = [PY, "-m", "src.main", "--db", db, "--index-name", coll, "--results", results_name,
           *_dedupe_options([*COMMON, *flags], ("--sparse-mode", "--milvus-sparse-mode"))]
    if kind == "load":
        cmd += ["--top-k", "10", "--skip-query", "--skip-validation"]
    else:
        cmd += ["--top-k", str(top_k), "--skip-indexing"]
        if transport == "grpc":
            cmd += ["--prefer-grpc"]
    d = run.dir / entry
    d.mkdir(parents=True, exist_ok=True)
    (d / f"{tag}.command.txt").write_text(f"cd {REPO} && " + " ".join(shlex.quote(c) for c in cmd) + "\n")
    if run.dry:
        return True
    run.log(f"{db} {tag} start")
    t0, started = time.time(), now()
    logf = d / f"{tag}.log"
    cpu = ClientCPU()
    try:
        with open(logf, "w") as f, cpu:
            rc = subprocess.run(cmd, cwd=REPO, stdout=f, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                timeout=LOAD_TIMEOUT_S if kind == "load" else SEARCH_TIMEOUT_S).returncode
    except subprocess.TimeoutExpired:
        rc = "timeout"
    cpu_avg, cpu_max = cpu.summary()
    text = logf.read_text(errors="replace")
    row = dict(entry=entry, collection=coll, db=db, label=label, step=kind, top_k=top_k, transport=transport, rep=rep, started=started,
               wall_s=round(time.time() - t0), log=str(logf.relative_to(run.dir)),
               client_cpu_avg_pct=cpu_avg, client_cpu_max_pct=cpu_max,
               **{k: summary_value(text, k) for k in ("indexing_s", "qps", "p99_ms", "ndcg", "recall")})
    ok = rc == 0 and (kind == "load" or (row["qps"] and row["ndcg"]))
    row["status"] = "ok" if ok else f"FAILED rc={rc}"
    if ok and kind != "load":  # every query must have succeeded (serial and concurrent); else the numbers are not valid
        summ = REPO / "results" / db / f"{results_name}_concurrency{CONCURRENCY}" / "summary.json"
        try:
            sj = json.load(open(summ))
            failed = {k: v for k, v in sj.items() if "failed" in k and isinstance(v, (int, float)) and v > 0}
        except Exception as e:
            failed = {"summary.json": f"unreadable ({type(e).__name__})"}
        if failed:
            ok = False
            row["status"] = f"FAILED queries {failed}"
    run.record(row)
    run.log(f"{db} {tag} -> {row['status']} ndcg={row['ndcg']} recall={row['recall']} qps={row['qps']} "
            f"p99={row['p99_ms']} client_cpu avg/max={cpu_avg}/{cpu_max}% ({row['wall_s']} s)")
    return ok


def run_db(run, db, label, coll, flags, entry):
    run.log(f"===== {entry}: {db} / {label} / collection {coll}")
    loaded = (entry, "load", "", "", "") in run.done
    if not run.dry:
        only_db_running(db, run, fresh=not loaded)
        if not loaded:
            existing = list_names(db)
            if coll in existing and os.environ.get("HQ_NO_WIPE") == "1":
                # this collection's load never finished (interrupted, e.g. instance stopped): only THIS collection is
                # removed and loaded again; other collections stay. Vespa: documents are re-fed and overwritten by id.
                if db == "vespa":
                    run.log(f"vespa: {coll} exists from an interrupted load - documents are re-fed (overwritten by id)")
                elif db == "endee":
                    rc, out = sh(["curl", "-s", "-m", "1800", "-X", "DELETE", "-H", f"Authorization: {cfg.ENDEE_TOKEN}",
                                  f"http://{HOST}:8080/api/v2/collection/{coll}"], timeout=1900)
                    run.log(f"endee: interrupted load - {coll} deleted before reloading: {out[-120:]}")
                else:
                    rc, out = py(DELETE[db].replace("H", HOST).replace("N", coll))
                    run.log(f"{db}: interrupted load - {coll} deleted before reloading: {out[-120:]}")
            elif coll in existing:
                raise RuntimeError(f"{db}: collection {coll} already exists - remove it or resume with the same RUN_DIR")
            footprint(db, coll, "baseline", run, entry)
    if not step(run, db, label, coll, flags, "load", entry=entry):
        run.log(f"{db}: load failed - skipping its searches")
        return
    if not run.dry and not loaded:
        footprint(db, coll, "after_load", run, entry)
    transports = ("rest", "grpc") if db == "qdrant" else ("default",)
    # resume: an entry whose searches were all done before must not be re-measured (the DB was just restarted, so its
    # footprint now would describe an empty, freshly started server and overwrite the real after_search values)
    all_done_before = loaded and all((entry, "search", str(k), tr, str(rep)) in run.done
                                     for k in TOP_KS for tr in transports for rep in range(1, REPEATS + 1))
    for k in TOP_KS:
        for tr in transports:
            for rep in range(1, REPEATS + 1):
                step(run, db, label, coll, flags, "search", k, tr, rep, entry=entry)
    if run.dry:
        return
    if all_done_before:
        run.log(f"{db}: all searches were done before this resume - after_search footprint kept as measured")
    else:
        footprint(db, coll, "after_search", run, entry)
    # cleanup
    if db in KEEP_COLLECTION:
        run.log(f"{db}: collection {coll} kept")
    elif db == "vespa":
        names = list_names("vespa")
        if names == [coll]:
            remote("~/db-builds/db.sh wipe vespa", timeout=900)
            (REPO / "vespa_schema_registry.json").unlink(missing_ok=True)
            run.log(f"vespa: wiped (held only {coll})")
        else:
            run.log(f"vespa: NOT wiped - schemas present: {names}")
    else:
        rc, out = py(DELETE[db].replace("H", HOST).replace("N", coll))
        left = list_names(db)
        run.log(f"{db}: deleted {coll}: {out[-80:]} ; remaining collections: {left or 'none'}")
        if db == "milvus" and not left:
            stop_db(db, run)
            remote("~/db-builds/db.sh wipe milvus", timeout=900)  # frees the files Milvus keeps ~3 h after a drop
            run.log("milvus: data wiped (no other collections)")
    stop_db(db, run)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("run_dir")
    ap.add_argument("--only", default="")
    ap.add_argument("--plan", default="msmarco", choices=list(PLANS))
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    run = Run(Path(a.run_dir), a.dry_run)
    plan = PLANS[a.plan]
    run.log(f"start  dry_run={a.dry_run}  plan={a.plan}: {[p[0] + '/' + p[1] for p in plan]}")
    for db, label, coll, flags in plan:
        if a.only and db not in a.only.split(","):
            continue
        try:
            run_db(run, db, label, coll, flags, entry=f"{db}_{label}")
        except Exception as e:  # keep going with the next DB
            run.log(f"{db}: ERROR {type(e).__name__}: {str(e)[:300]}")
            try:
                stop_db(db, run)
            except Exception:
                pass
    res = REPO / "results"
    if res.exists() and not a.dry_run:  # the pipeline's own output (gitignored) -> keep with the run
        (run.dir / "pipeline_results").mkdir(exist_ok=True)   # merge (the runner may be called once per DB)
        subprocess.run(["cp", "-r", str(res) + "/.", str(run.dir / "pipeline_results")])
        subprocess.run(["rm", "-rf", str(res)])
    if not a.dry_run:
        rc, out = sh([sys.executable, str(HERE / "collect.py"), str(run.dir)], timeout=600)
        run.log(f"collect: {'ok' if rc == 0 else 'FAILED ' + out[-300:]}")
    run.log("##### ALL DONE")


if __name__ == "__main__":
    main()
