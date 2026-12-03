#!/usr/bin/env python3
"""RAM measurement, Cohere 1M dense, best precision per DB (the configs of the 10M / filter runs).

    ram_disk.py run      [--dbs "endee milvus qdrant vespa redis"] [--run-id ID] [--scale 1m|10m]   (resumable: finished DBs skipped)
    ram_disk.py restore                                                           put every DB's original data back (after a crash)
    ram_disk.py plan                                                              print what would run, touches nothing

Every DB is measured THE SAME WAY, from the Linux kernel's cgroup v2 accounting of the DB's own cgroup:
  Docker DBs: their container cgroup;  Endee: ndd is started inside its own systemd scope (sudo systemd-run --scope),
  only for accounting - no memory limit, same binary, same settings as endee_tmux.sh.

Clean state without deleting anything: each Docker DB's data folder (~/db-builds/<db>/volumes) is RENAMED to
volumes.keep_ram1m for the test and renamed back afterwards (Vespa: a separate compose project 'vespa_ram1m', so its own
named volumes); Endee uses its own data dir ~/ndd/data_ram1m. Test data is deleted at the end, originals restored.
The OS page cache is dropped before every start (otherwise pages cached before a restart stay charged to the old cgroup and
the new one would look smaller than it is).

Phases per DB (measurement = cgroup + every process + host meminfo + the DB's own numbers):
  baseline          fresh start, empty
  after_load        VectorDBBench load (insert + optimise / index build), idle 60 s     + peak during the load (1 s samples)
  after_search_hot  one search pass (serial + 30 s concurrency 16) right after the load
  after_restart     DB stopped, page cache dropped, started, collection fully ready, idle 60 s, no query yet (cold)
  steady            one search pass after the restart, idle 30 s   <- the value to publish (only what searching needs)
  steady_2          a second pass, to show it is stable                                   + peak during the searches
then disk (data folder size; Redis: forced RDB save AFTER all RAM measurements, a save forks and would inflate the peak).

--scale 10m: the 10M filter collections (Cohere 10M, same configs, loaded with labels) are NOT loaded again but RESTORED from
their S3 backups (s3://your-backup-bucket/Other_DB_Backups/dense_10m_filter/, only read), streamed S3 -> client -> DB host
(nothing staged on the client). Phases: baseline (fresh, empty) -> after_restore (restored, page cache dropped, started,
collection ready, idle 60 s, no query = cold) -> steady (1 search pass, Performance768D10M) -> steady_2. No load peak (no load).
The restored copy is deleted at the end; S3 is not changed.
"""
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.normpath(_os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "..")))
import cfg  # noqa: E402  (settings from config.sh)
import argparse
import datetime as dt
import glob
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = Path(cfg.REPO_DIR)
PY = str(REPO / "venv/bin/python")
VDBB = str(REPO / "venv/bin/vectordbbench")
HOST = cfg.DB_HOST
SSH_TARGET = cfg.SSH_TARGET
DATASET_LOCAL_DIR = os.environ.get("DATASET_LOCAL_DIR", f"{cfg.DATASET_DIR}")
K, CONC, CONC_DUR, M, EF_CON, EF_SEARCH = 30, 16, 30, 16, 128, 128
SETTLE_S = int(os.environ.get("RAM_SETTLE_S", "60"))
LOAD_TIMEOUT, SEARCH_TIMEOUT = 14400, 3600   # generous: a step is only cut off if it really hangs
SEARCH_TIMEOUT = int(os.environ.get("RAM_SEARCH_TIMEOUT", SEARCH_TIMEOUT))   # override for very slow tiers (8 GB rerun, )
N_DOCS = 1_000_000
ENDEE_TOKEN = f"{cfg.ENDEE_TOKEN}"
ENDEE_DATA = f"{cfg.NDD_DIR}/data_ram1m"
# extra ndd env for ONE special run only (e.g. RAM_ENDEE_EXTRA_ENV="NDD_VECTOR_CACHE_PERCENTAGE=0"); empty = standard settings
ENDEE_EXTRA_ENV = " ".join(x for x in os.environ.get("RAM_ENDEE_EXTRA_ENV", "").split() if re.fullmatch(r"NDD_[A-Z0-9_]+=[0-9A-Za-z._-]+", x))
VESPA_PROJECT = "vespa_ram1m"
KEEP = "volumes.keep_ram1m"
MARK = "RAM1M_TEST_DATA"          # marker file put into a TEST volumes folder; only such a folder is ever deleted
DBB = "~/db-builds"
CONTAINERS = {"qdrant": ["qdrant"], "redis": ["redis"], "vespa": ["vespa"],
              "milvus": ["milvus-standalone", "milvus-etcd", "milvus-minio"]}
RESULT_DIR = {"endee": "Endee", "milvus": "Milvus", "qdrant": "QdrantLocal", "vespa": "Vespa", "redis": "Redis"}

# best precision per DB = the configs of the 10M / filter runs (filters.sh db_def), dense only (no label field)
CONF = {
    "endee": ("ram1m_endee_int16", "endee", "int16",
              ["--token", ENDEE_TOKEN, "--region", "location", "--base-url", f"http://{HOST}:8080/api/v2",
               "--m", M, "--ef-con", EF_CON, "--ef-search", EF_SEARCH, "--space-type", "cosine", "--precision", "int16"]),
    "milvus": ("ram1m_milvus_hnsw_vecfield_bf16", "milvushnsw", "HNSW, BFLOAT16 vector field (standard VectorDBBench load)",
               ["--uri", f"http://{HOST}:19530", "--m", M, "--ef-construction", EF_CON, "--ef-search", EF_SEARCH,
                "--vector-dtype", "bfloat16"]),
    "qdrant": ("ram1m_qdrant_turbo16", "qdrantlocal", "turbo16",
               ["--url", f"http://{HOST}:6333", "--m", M, "--ef-construct", EF_CON, "--hnsw-ef", EF_SEARCH,
                "--datatype", "turbo16", "--prefer-grpc", "true"]),
    "vespa": ("ram1m_vespa_bfloat16", "vespa", "bfloat16",
              ["--uri", f"http://{HOST}", "--port", "8080", "--config-port", "19071", "--m", M,
               "--ef-construction", EF_CON, "--ef-search", EF_SEARCH, "--quantization", "bfloat16"]),
    "redis": ("ram1m_redis_float16", "redis", "FLOAT16",
              ["--host", HOST, "--port", "6379", "--password", f"{cfg.REDIS_PASSWORD}", "--no-ssl", "--cmd", "--m", M,
               "--ef-construction", EF_CON, "--ef-runtime", EF_SEARCH, "--vector-type", "FLOAT16"]),
}
ALL_DBS = ["endee", "milvus", "qdrant", "vespa", "redis"]

RUN: Path = None  # set in main
SCALE = "1m"
CASE_TYPE = "Performance768D1M"
READY_MULT = 1          # longer start-up waits at 10M
S3B = f"{cfg.S3_BACKUP}"
S3_KEYS = {"endee": "endee/e10m_int16_labels_20261116.tar",
           "milvus": "milvus/m10m_filter_hnsw_vecfield_bf16_std_20261116.tar",
           "qdrant": "qdrant/q10m_filter_turbo16-5544786739204966-2026-11-16-10-56-25-0.snapshot",
           "vespa": "vespa/vespa_vespa-var_v10m_filter_bfloat16_20261116.tar",
           "redis": "redis/r10m_filter_float16_dump_20261116.rdb"}
# the 10M filter collections: same configs as CONF, names of the 10M run (Milvus: read from the restored DB), labels loaded
CONF10 = {
    "endee": ("e10m_int16_labels", "endee", "int16 (10M filter collection)", None),
    "milvus": (None, "milvushnsw", "HNSW, BFLOAT16 vector field (10M filter collection, standard VectorDBBench load)", None),
    "qdrant": ("q10m_filter_turbo16", "qdrantlocal", "turbo16 (10M filter collection)", None),
    "vespa": ("v10m_filter_bfloat16", "vespa", "bfloat16 (10M filter collection)", ["--label-field"]),
    "redis": ("r10m_filter_float16", "redis", "FLOAT16 (10M filter collection)", None),
}


# ---------------------------------------------------------------------------------------------------------- helpers
def log(msg):
    line = f"[{dt.datetime.now():%F %T}] {msg}"
    print(line, flush=True)
    if RUN:
        with open(RUN / "run.log", "a") as f:
            f.write(line + "\n")


def ssh(cmd, timeout=900, inp=None, check=False):
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", SSH_TARGET, cmd], input=inp,
                       capture_output=True, text=True, timeout=timeout, stdin=None if inp is not None else subprocess.DEVNULL)
    if check and r.returncode != 0:
        raise RuntimeError(f"ssh failed ({r.returncode}): {cmd[:150]} -> {(r.stderr or r.stdout)[-300:]}")
    return r.returncode, (r.stdout or "").strip()


def wait_for(fn, what, timeout_s, every=5):
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        try:
            if fn():
                return round(time.time() - t0)
        except Exception:
            pass
        time.sleep(every)
    raise RuntimeError(f"{what}: not reached within {timeout_s}s")


def drop_caches():
    ssh("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null", check=True)


def ndd_pid():
    return ssh("pgrep -f '^./build/ndd' | head -1")[1]


# --------------------------------------------------------------------------------------------- start / stop / isolate
def stop_ndd():
    pid = ndd_pid()
    if not pid:
        return
    ssh("tmux send-keys -t ndd C-c")
    wait_for(lambda: not ndd_pid(), "ndd stop", 3600, 2)


def redis_save_if_running():
    ssh(f"docker ps --format '{{{{.Names}}}}' | grep -qx redis && timeout 3600 docker exec redis redis-cli -a {cfg.REDIS_PASSWORD} --no-auth-warning SAVE",
        timeout=3700)


def stop_everything():
    """nothing but the DB under test may run: all Docker DBs (both Vespa projects) down, ndd stopped"""
    stop_ndd()
    redis_save_if_running()
    ssh(f"cd {DBB} && ./db.sh stop all >/dev/null 2>&1; cd vespa && docker compose -p vespa_ram1m down >/dev/null 2>&1; docker compose -p vespa_ram10m down >/dev/null 2>&1; true",
        timeout=1800)
    rc, n = ssh("docker ps -q | wc -l")
    if n.strip() != "0":
        raise RuntimeError(f"containers still running after stop: {n}")


def isolate(db):
    """original data out of the way (rename), so the DB starts empty. Idempotent (resume)."""
    if db == "endee" or db == "vespa":
        return  # endee: own data dir; vespa: own compose project + named volumes
    d = f"{DBB}/{db}"
    rc, out = ssh(f"cd {d}; if [ -e {KEEP} ]; then echo already; elif [ -e volumes ]; then sudo mv volumes {KEEP} && echo moved; "
                  f"else echo none; fi", check=True)
    log(f"  {db}: original data folder -> {KEEP}: {out}")
    if out == "already":  # resume: the current 'volumes' (if any) must be test data from this script
        rc2, o2 = ssh(f"cd {d}; [ ! -e volumes ] && echo absent || {{ sudo test -e volumes/{MARK} && echo test || echo UNKNOWN; }}")
        if o2 == "UNKNOWN":
            raise RuntimeError(f"{d}/volumes exists, is not marked as test data and {KEEP} exists too - resolve by hand")


def wipe_test_data(db):
    if db == "endee":
        ssh(f"rm -rf {ENDEE_DATA}", check=True, timeout=3600)
    elif db == "vespa":
        ssh(f"cd {DBB}/vespa && docker compose -p {VESPA_PROJECT} down -v >/dev/null 2>&1; true", timeout=3600)
    else:
        d = f"{DBB}/{db}"
        rc, out = ssh(f"cd {d}; if [ ! -e volumes ]; then echo none; elif sudo test -e volumes/{MARK}; then sudo rm -rf volumes && echo wiped; "
                      f"else echo NOT_MARKED; fi", check=True, timeout=3600)
        if out == "NOT_MARKED":
            raise RuntimeError(f"{d}/volumes is not marked as test data - NOT deleted")


def restore(db):
    if db in ("endee", "vespa"):
        return
    d = f"{DBB}/{db}"
    # test data still there (failed run, or RAM_KEEP_TEST_DATA=1): renamed to volumes.ram1m_<time> first (only if marked)
    rc, out = ssh(f"cd {d}; if [ -e {KEEP} ] && [ -e volumes ] && sudo test -e volumes/{MARK}; then "
                  f"sudo mv volumes volumes.ram1m_$(date +%Y%m%d_%H%M%S) && echo -n 'test data kept aside, '; fi; "
                  f"if [ -e {KEEP} ] && [ ! -e volumes ]; then sudo mv {KEEP} volumes && echo restored; "
                  f"elif [ -e {KEEP} ]; then echo BOTH_EXIST; else echo nothing_to_restore; fi", check=True)
    log(f"  {db}: original data: {out}")
    if out == "BOTH_EXIST":
        raise RuntimeError(f"{d}: volumes and {KEEP} both exist - not touched, resolve by hand")


def start_db(db):
    """start (fresh process / new cgroup). Returns the list of cgroup paths of the DB."""
    if db == "endee":
        ssh(f"mkdir -p {ENDEE_DATA}", check=True)
        unit = f"ndd-ram1m-{int(time.time())}"
        inner = (f"cd {cfg.NDD_DIR} && ulimit -n 5000; exec env NDD_DATA_DIR={ENDEE_DATA} NDD_NUM_PARALLEL_INSERTS=8 {ENDEE_EXTRA_ENV} "
                 f"NDD_SERVER_PORT=8080 NDD_ROOT_TOKEN={cfg.ENDEE_ROOT_TOKEN} ./build/ndd")
        cmd = f"sudo systemd-run --scope --quiet --unit={unit} --uid=admin --gid=admin -p MemoryAccounting=yes bash -c {shlex.quote(inner)}"
        ssh("tmux has-session -t ndd 2>/dev/null || tmux new-session -d -s ndd")
        ssh(f"tmux send-keys -t ndd {shlex.quote(cmd)} Enter", check=True)
        wait_for(lambda: subprocess.run(["curl", "-sf", "-m", "3", f"http://{HOST}:8080/api/v2/health"],
                                        capture_output=True).returncode == 0, "ndd health", 1800 * READY_MULT, 2)
        (RUN / "endee" / "unit.txt").write_text(unit)
        # the benchmark token 'ENDEE_TOKEN' impersonates the db 'bench'; a fresh data dir does not have it yet
        dbs = ssh(f"curl -s -m 30 -H 'Authorization: {cfg.ENDEE_TOKEN}' localhost:8080/api/v2/admin/dbs")[1]
        if '"bench"' not in dbs:
            out = ssh(f"curl -s -m 30 -X POST -H 'Authorization: {cfg.ENDEE_TOKEN}' -H 'Content-Type: application/json' "
                      "localhost:8080/api/v2/admin/dbs -d '{\"db_name\":\"bench\",\"db_type\":\"enterprise\"}'")[1]
            if '"bench"' not in out:
                raise RuntimeError(f"endee: could not create db 'bench': {out[:200]}")
            log("  endee: db 'bench' created in the fresh data dir")
    elif db == "vespa":
        ssh(f"cd {DBB}/vespa && docker compose -p {VESPA_PROJECT} up -d 2>&1 | grep -iE 'error|denied'; true", timeout=900)
        wait_for(lambda: ssh(f"curl -sf -m 5 localhost:19071/state/v1/health")[1].find('"up"') >= 0, "vespa config server", 1800 * READY_MULT)
    else:
        rc, out = ssh(f"cd {DBB} && ./db.sh start {db}", timeout=1200)
        # db.sh waits only 2 min; with a large collection (10M restore) the DB needs much longer -> wait here instead
        if "NOT ready" in out:
            log(f"  {db}: db.sh gave up after 2 min (normal with a large collection) - waiting up to {1800 * READY_MULT}s")
        health = {"qdrant": "curl -sf -m 5 localhost:6333/readyz",
                  "milvus": "curl -sf -m 5 localhost:9091/healthz",
                  "redis": f"docker exec redis redis-cli -a {cfg.REDIS_PASSWORD} --no-auth-warning ping | grep -qx PONG"}[db]
        t = wait_for(lambda: ssh(health, timeout=60)[0] == 0, f"{db} health", 1800 * READY_MULT, 5)
        log(f"  {db} answering after start (+{t}s)")
        ssh(f"cd {DBB}/{db} && sudo touch volumes/{MARK}", check=True)
    return cgroups(db)


def cgroups(db):
    if db == "endee":
        unit = (RUN / "endee" / "unit.txt").read_text().strip()
        cg = ssh(f"systemctl show -p ControlGroup --value {unit}.scope", check=True)[1]
        if not cg:
            raise RuntimeError(f"no cgroup for {unit}.scope")
        return {"ndd": cg}
    res = {}
    for c in CONTAINERS[db]:
        cid = ssh(f"docker inspect -f '{{{{.Id}}}}' {c}", check=True)[1]
        res[c] = f"/system.slice/docker-{cid}.scope"
    return res


def stop_db(db):
    if db == "endee":
        stop_ndd()
    elif db == "vespa":
        ssh(f"cd {DBB}/vespa && docker compose -p {VESPA_PROJECT} down >/dev/null 2>&1; true", timeout=1800)
    else:
        if db == "redis":
            redis_save_if_running()
        ssh(f"cd {DBB} && ./db.sh stop {db} >/dev/null 2>&1; true", timeout=1800)


# --------------------------------------------------------------------------------------------- readiness after restart
def ready_full(db, coll):
    """the collection is completely loaded and searchable - without running a search query"""
    if db == "endee":
        import endee
        nd = endee.Endee(token=ENDEE_TOKEN)
        nd.set_base_url(f"http://{HOST}:8080/api/v2")
        return wait_for(lambda: nd.get_collection(coll) is not None, "endee collection", 1800 * READY_MULT)
    if db == "qdrant":
        import requests
        def ok():
            r = requests.get(f"http://{HOST}:6333/collections/{coll}", timeout=10).json()["result"]
            return r["status"] == "green" and r.get("points_count") == N_DOCS
        return wait_for(ok, "qdrant collection green", 1800 * READY_MULT)
    if db == "milvus":
        from pymilvus import MilvusClient
        wait_for(lambda: ssh("curl -s -m 5 localhost:9091/healthz")[1] == "OK", "milvus health", 900 * READY_MULT)
        c = MilvusClient(uri=f"http://{HOST}:19530", timeout=1800 * READY_MULT)
        c.load_collection(coll)
        return wait_for(lambda: "Loaded" in str(c.get_load_state(coll).get("state")), "milvus collection loaded", 1800 * READY_MULT)
    if db == "vespa":
        def ok():
            out = ssh("docker exec vespa curl -s localhost:19092/prometheus/v1/values | "
                      "grep '^content_proton_documentdb_documents_total_last' ")[1]
            import re
            vals = [float(m.group(1)) for l in out.splitlines() if coll.lower() in l.lower()
                    for m in [re.search(r"\}\s+([0-9.eE+-]+)", l)] if m]   # "metric{labels} VALUE TIMESTAMP"
            return any(v == N_DOCS for v in vals)
        wait_for(lambda: ssh("curl -s -m 5 localhost:8080/state/v1/health")[1].find('"up"') >= 0, "vespa container", 1800 * READY_MULT)
        return wait_for(ok, "vespa documents loaded", 1800 * READY_MULT, 10)
    if db == "redis":
        import redis
        r = redis.Redis(host=HOST, password=f"{cfg.REDIS_PASSWORD}", socket_timeout=10)
        def ok():
            info = r.ft(coll).info()
            return int(info["num_docs"]) == N_DOCS and float(info.get("percent_indexed", 1)) >= 1.0
        return wait_for(ok, "redis index built", 3600 * READY_MULT, 10)


# ------------------------------------------------------------------------------------------------- measurement
REMOTE = (HERE / "ram_remote.py").read_text()


def native(db, coll):
    """the DB's own memory accounting (cross-check, not the main number)"""
    sys.path.insert(0, os.path.join(cfg.PUB_DIR, "8_hybrid_msmarco"))
    os.environ["ENDEE_DATA_DIR"] = ENDEE_DATA
    os.environ.setdefault("VESPA_CONTAINER", "vespa")
    import footprint as fp
    try:
        if db == "redis":  # no BGSAVE here (a fork would show up in the peak)
            import redis
            r = redis.Redis(host=HOST, password=f"{cfg.REDIS_PASSWORD}", socket_timeout=30)
            mem = r.info("memory")
            out = {k: mem.get(k) for k in ("used_memory", "used_memory_rss", "used_memory_peak", "used_memory_dataset",
                                            "used_memory_overhead", "mem_fragmentation_ratio", "allocator_allocated",
                                            "allocator_resident")}
            try:
                fi = r.ft(coll).info()
                mb = lambda k: float(fi.get(k, 0)) * 1048576
                out.update(index_total_bytes=mb("total_index_memory_sz_mb"), vector_index_bytes=mb("vector_index_sz_mb"),
                           doc_table_bytes=mb("doc_table_size_mb"), num_docs=fi.get("num_docs"))
            except Exception as e:
                out["ft_info_error"] = str(e)[:150]
            return out
        if db == "qdrant":
            import requests
            info = requests.get(f"http://{HOST}:6333/collections/{coll}", timeout=30).json()["result"]
            return {"points": info.get("points_count"), "segments": info.get("segments_count"),
                    "config": info.get("config")}
        return {"milvus": fp.native_milvus, "vespa": fp.native_vespa, "endee": fp.native_endee}[db](coll)
    except Exception as e:
        return {"error": repr(e)[:300]}


def measure(db, coll, phase, cgs, extra=None):
    rc, out = ssh("sudo python3 - " + " ".join(cgs.values()), inp=REMOTE, timeout=900)
    if rc != 0:
        raise RuntimeError(f"remote measurement failed: {out[-300:]}")
    data = {"db": db, "collection": coll, "phase": phase, "ts": time.time(), "time": f"{dt.datetime.now():%F %T}",
            "cgroups": {name: json.loads(out)[path] for name, path in cgs.items()},
            "host": json.loads(out)["_host_meminfo"], "host_used_like_free": json.loads(out)["_host_used_like_free"]}
    data["native"] = native(db, coll) if phase != "baseline" else (native(db, None) if db == "endee" else None)
    if extra:
        data.update(extra)
    (RUN / db / f"{phase}.json").write_text(json.dumps(data, indent=1))
    main = data["cgroups"][list(cgs)[0]]
    st = main["stat"]
    log(f"  {phase:17s} {list(cgs)[0]}: current {main['memory.current']/2**20:9.1f} MiB | anon {st.get('anon',0)/2**20:9.1f} "
        f"| file {st.get('file',0)/2**20:9.1f} (mapped {st.get('file_mapped',0)/2**20:8.1f}) | kernel {st.get('kernel',0)/2**20:7.1f} "
        f"| peak {main['memory.peak']/2**20:9.1f} MiB")
    return data


class Sampler:
    """1 s samples of memory.current / anon / file / file_mapped of every cgroup of the DB during a phase"""

    def __init__(self, db, phase, cgs):
        self.path = RUN / db / f"samples_{phase}.csv"
        names = list(cgs)
        loop = "; ".join(
            f"echo {n} $(cat /sys/fs/cgroup{p}/memory.current) "
            f"$(grep -E '^(anon|file|file_mapped) ' /sys/fs/cgroup{p}/memory.stat | awk '{{print $2}}' | tr '\\n' ' ')"
            for n, p in cgs.items())
        script = f"while :; do t=$(date +%s.%N); {{ {loop}; }} | sed \"s/^/$t /\"; sleep 1; done"
        self.f = open(self.path, "w")
        self.f.write("ts cgroup current anon file file_mapped\n")
        self.f.flush()   # before ssh writes to the same file
        self.p = subprocess.Popen(["ssh", "-o", "BatchMode=yes", SSH_TARGET, script], stdout=self.f,
                                  stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL, start_new_session=True)
        self.names = names

    def stop(self):
        try:
            os.killpg(self.p.pid, signal.SIGTERM)
        except Exception:
            pass
        self.p.wait(timeout=30)
        self.f.close()
        peak = {}
        for line in open(self.path).read().splitlines()[1:]:
            p = line.split()
            if len(p) < 6 or not all(x.isdigit() for x in p[2:6]):
                continue
            n, vals = p[1], [int(x) for x in p[2:6]]
            pk = peak.setdefault(n, {"current": 0, "anon": 0, "file": 0, "file_mapped": 0, "samples": 0})
            for k, v in zip(("current", "anon", "file", "file_mapped"), vals):
                pk[k] = max(pk[k], v)
            pk["samples"] += 1
        return peak


# ------------------------------------------------------------------------------------------------- VectorDBBench
def vdbb(db, step, mode):
    coll, sub, _, flags = CONF[db]
    tl = f"ram{SCALE}_{db}_{step}"
    stage = (["--drop-old", "--load", "--skip-search-serial", "--skip-search-concurrent"] if mode == "load" else
             ["--skip-drop-old", "--skip-load", "--search-serial", "--search-concurrent"])
    args = [sub, *[str(x) for x in flags], "--collection-name", coll, "--case-type", CASE_TYPE, "--k", str(K),
            "--num-concurrency", str(CONC), "--concurrency-duration", str(CONC_DUR), "--concurrency-timeout", "3600",
            "--task-label", tl, "--db-label", f"ram{SCALE}_{db}", *stage]
    cmd_txt = f"NUM_PER_BATCH=1000 DATASET_LOCAL_DIR={DATASET_LOCAL_DIR} vectordbbench " + " ".join(shlex.quote(a) for a in args)
    (RUN / db / f"{step}.command.txt").write_text(cmd_txt + "\n")
    with open(RUN / "commands.txt", "a") as f:
        f.write(f"# {db} / {step}\n{cmd_txt}\n\n")
    if mode == "load":
        for p in (REPO / f"insert_checkpoint_{coll}.json", REPO / "insert_checkpoint_unknown_index.json"):
            p.unlink(missing_ok=True)
    env = {**os.environ, "NUM_PER_BATCH": "1000", "DATASET_LOCAL_DIR": DATASET_LOCAL_DIR, "VESPA_QUERY_TIMEOUT": "30s",
           "VESPA_DEPLOY_TIMEOUT_S": "3600"}   # Vespa client re-deploys its app on every run; default wait only 10 min
    if SCALE == "10m":
        env["VESPA_DISK_LIMIT"] = "0.9"   # as in the 10M run, so the Vespa client re-deploys the identical application
    env.pop("RESULTS_LOCAL_DIR", None)
    env.pop("MILVUS_FORCE_MERGE_TARGET_MB", None)   # standard VectorDBBench Milvus load
    env.pop("MILVUS_SKIP_SORT_WAIT", None)
    t0 = time.time()
    with open(RUN / db / f"{step}.log", "w") as lf:
        p = subprocess.Popen([VDBB, *args], cwd=REPO, env=env, stdout=lf, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            rc = p.wait(timeout=LOAD_TIMEOUT if mode == "load" else SEARCH_TIMEOUT)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            raise RuntimeError(f"{step} timed out")
    secs = round(time.time() - t0)
    res = sorted(glob.glob(str(REPO / f"vectordb_bench/results/{RESULT_DIR[db]}/result_*_{tl}_*.json")), key=os.path.getmtime)
    logtxt = (RUN / db / f"{step}.log").read_text(errors="ignore")
    if rc != 0 or not res or "failed to run" in logtxt or "Please install client" in logtxt:
        raise RuntimeError(f"{step} FAILED (rc {rc}) - see {RUN / db / (step + '.log')}")
    r = json.load(open(res[-1]))["results"][0]["metrics"]
    (RUN / db / f"{step}.result.json").write_text(Path(res[-1]).read_text())
    if mode == "search" and r.get("recall", 0) == 0 and r.get("qps", 0) == 0:
        raise RuntimeError(f"{step}: all-zero result (failed case) - see {RUN / db / (step + '.log')}")
    errs = logtxt.count("search_embedding error") + logtxt.count("Serial search failed")
    out = {"step": step, "seconds": secs, "recall": r.get("recall"), "ndcg": r.get("ndcg"), "qps": r.get("qps"),
           "serial_p99_s": r.get("serial_latency_p99"), "load_duration_s": r.get("load_duration"),
           "insert_s": r.get("insert_duration"), "optimize_s": r.get("optimize_duration"), "failed_calls": errs}
    log(f"  {step} ok in {secs}s: " + ", ".join(f"{k} {v}" for k, v in out.items() if k not in ("step", "seconds") and v))
    return out



# ------------------------------------------------------------------------------------------------- 10M: restore from S3
def s3_size(key):
    r = subprocess.run(["aws", "s3api", "head-object", "--bucket", f"{cfg.S3_BUCKET}", "--key",
                        f"Other_DB_Backups/dense_10m_filter/{key}", "--query", "ContentLength", "--output", "text"],
                       capture_output=True, text=True, timeout=120)
    return int(r.stdout.strip())


def stream(key, remote_cmd, timeout=4 * 3600):
    """S3 object -> this client (pipe only, nothing written here) -> DB host stdin of remote_cmd. S3 is only read."""
    t0 = time.time()
    r = subprocess.run(["bash", "-o", "pipefail", "-c",
                        f"aws s3 cp {S3B}/{key} - | ssh -o BatchMode=yes {SSH_TARGET} {shlex.quote(remote_cmd)}"],
                       capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"streaming {key} failed (rc {r.returncode}): {(r.stderr or r.stdout)[-300:]}")
    log(f"  streamed {key} from S3 in {round(time.time() - t0)}s")


def check_file(path, key):
    got = int(ssh(f"sudo stat -c %s {path}", check=True)[1])
    want = s3_size(key)
    if got != want:
        raise RuntimeError(f"{path}: {got} bytes on the DB host, S3 object has {want}")
    log(f"  {path}: {got} bytes = S3 size")


def restore_10m(db):
    """put the 10M collection in place. Called right after the baseline (DB running, empty). Leaves the DB STOPPED."""
    key = S3_KEYS[db]
    A, J = f"Authorization: {cfg.ENDEE_TOKEN}", "Content-Type: application/json"
    if db == "endee":
        f = f"{cfg.NDD_DIR}/ram10m_upload.tar"
        stream(key, f"cat > {f}")
        check_file(f, key)
        up = ssh(f"curl -s -m 14400 -X POST 'localhost:8080/api/v2/backup/upload?name=ram10m_bk' -H '{A}' "
                 f"-H 'Content-Type: application/x-tar' -T {f}", timeout=15000)[1]
        log(f"  endee upload: {up[:200]}")
        ssh(f"rm -f {f}")
        rs = ssh(f"curl -s -m 600 -X POST localhost:8080/api/v2/backup/ram10m_bk/restore -H '{A}' -H '{J}' "
                 f"-d '{{\"target_collection_name\":\"{CONF[db][0]}\"}}'")[1]
        log(f"  endee restore: {rs[:200]}")
        st = {}
        def done():
            st["s"] = ssh(f"curl -s -m 10 -H '{A}' localhost:8080/api/v2/status/restore")[1]
            return any(w in st["s"] for w in ('"completed"', '"failed"', '"error"'))
        wait_for(done, "endee restore", 4 * 3600, 15)
        log(f"  endee restore status: {st['s'][:300]}")
        if '"completed"' not in st["s"]:
            raise RuntimeError("endee restore did not complete")
        ssh(f"rm -rf {ENDEE_DATA}/backups")
        stop_ndd()
    elif db == "qdrant":
        f = f"{cfg.DB_HOME}/ram10m_qdrant.snapshot"     # outside the DB's data folder; deleted after the upload
        stream(key, f"cat > {f}")
        check_file(f, key)
        # upload API (the server's Qdrant compose has no host mount for /qdrant/snapshots, so recover-from-path fails)
        out = ssh(f"curl -s -m 14400 -X POST 'localhost:6333/collections/{CONF[db][0]}/snapshots/upload?priority=snapshot&wait=true' "
                  f"-F snapshot=@{f}", timeout=15000)[1]
        log(f"  qdrant recover: {out[:200]}")
        if '"result":true' not in out.replace(" ", ""):
            raise RuntimeError(f"qdrant recover failed: {out[:300]}")
        ssh(f"sudo rm -f {f}")
        stop_db(db)
    elif db == "milvus":
        stop_db(db)
        d = f"{DBB}/milvus/volumes"
        ssh(f"cd {d} && sudo find . -mindepth 1 -maxdepth 1 ! -name {MARK} -exec rm -rf {{}} +", check=True, timeout=3600)
        stream(key, f"sudo tar xpf - -C {d}")
        sizes = ssh(f"sudo du -sh {d}/etcd {d}/minio")[1].replace("\n", " ")
        log(f"  milvus restored: {sizes}")
    elif db == "vespa":
        stop_db(db)
        d = f"/var/lib/docker/volumes/{VESPA_PROJECT}_vespa-var/_data"
        ssh(f"sudo test -d {d} && sudo find {d} -mindepth 1 -delete", check=True, timeout=3600)
        stream(key, f"sudo tar xpf - -C {d}")
        size = ssh(f"sudo du -sh {d}")[1]
        log(f"  vespa restored: {size}")
    elif db == "redis":
        stop_db(db)
        f = f"{cfg.DB_BUILDS}/redis/volumes/redis/dump.rdb"
        stream(key, f"sudo sh -c 'cat > {f}'")
        check_file(f, key)


def run_db_10m(db):
    d = RUN / db
    d.mkdir(parents=True, exist_ok=True)
    if (d / "DONE").exists():
        log(f"===== {db}: done before - skipped")
        return True
    log(f"===== {db} 10M: {CONF[db][2]}  (restored from {S3B}/{S3_KEYS[db]})")
    steps, ok = {}, False
    try:
        free = int(ssh("df -BG --output=avail / | tail -1 | tr -dc 0-9", check=True)[1])
        if free < 100:
            raise RuntimeError(f"only {free} GB free on the DB host (needs ~100 GB)")
        stop_everything()
        isolate(db)
        wipe_test_data(db)
        drop_caches()
        cgs = start_db(db)
        time.sleep(SETTLE_S)
        measure(db, CONF[db][0], "baseline", cgs)
        restore_10m(db)
        drop_caches()
        cgs = start_db(db)
        if db == "milvus":
            from pymilvus import MilvusClient
            wait_for(lambda: ssh("curl -s -m 5 localhost:9091/healthz")[1] == "OK", "milvus health", 3600)
            names = MilvusClient(uri=f"http://{HOST}:19530", timeout=600).list_collections()
            if len(names) != 1:
                raise RuntimeError(f"milvus: expected 1 restored collection, found {names}")
            CONF["milvus"] = (names[0],) + CONF["milvus"][1:]
            log(f"  milvus collection: {names[0]}")
        coll = CONF[db][0]
        (d / "collection.txt").write_text(coll + "\n")
        waited = ready_full(db, coll)
        log(f"  restored collection ready after {waited}s")
        time.sleep(SETTLE_S)
        measure(db, coll, "after_restore", cgs, {"ready_after_s": waited})
        environment(db, coll)
        s = Sampler(db, "steady", cgs)
        try:
            steps["steady"] = vdbb(db, "steady", "search")
            time.sleep(30)
            measure(db, coll, "steady", cgs, {"step": steps["steady"]})
            steps["steady_2"] = vdbb(db, "steady_2", "search")
        finally:
            peak_search = s.stop()
        time.sleep(30)
        measure(db, coll, "steady_2", cgs, {"step": steps["steady_2"], "sampled_peak_during_searches": peak_search})
        if os.environ.get("RAM_EXTRA_WARM_PASS") == "1":   # memory-tier test: 2 warm passes after the cold one
            steps["steady_3"] = vdbb(db, "steady_3", "search")
            time.sleep(30)
            measure(db, coll, "steady_3", cgs, {"step": steps["steady_3"]})
        path = {"endee": ENDEE_DATA, "vespa": f"/var/lib/docker/volumes/{VESPA_PROJECT}_vespa-var/_data"}.get(db, f"{DBB}/{db}/volumes")
        disk = {"data_folder": path, "bytes": int((ssh(f"sudo du -sb {path} | cut -f1")[1] or "0").split()[0])}
        (d / "disk.json").write_text(json.dumps(disk, indent=1))
        log(f"  disk {disk['bytes']/2**20:.1f} MiB ({path})")
        ok = True
    except Exception as e:
        log(f"  {db} FAILED: {e!r}")
    finally:
        (d / "steps.json").write_text(json.dumps(steps, indent=1))
        try:
            stop_db(db)
            wipe_test_data(db)          # the restored 10M copy is always deleted (S3 keeps the backup)
            log(f"  {db}: restored 10M copy deleted from the DB host")
            restore(db)
        except Exception as e:
            log(f"  {db}: CLEANUP PROBLEM: {e!r} - run 'ram_disk.py restore' after checking")
            ok = False
    if ok:
        (d / "DONE").write_text(f"{dt.datetime.now():%F %T}\n")
    return ok

# ------------------------------------------------------------------------------------------------- one DB
def environment(db, coll):
    lines = [f"time {dt.datetime.now():%F %T}", f"db {db}  collection {coll}  config {CONF[db][2]}"]
    if db == "endee":
        lines.append(f"endee extra env (non-standard if not empty): '{ENDEE_EXTRA_ENV}'")
    for c in ["uname -r", "cat /sys/kernel/mm/transparent_hugepage/enabled", "cat /proc/sys/vm/swappiness",
              "swapon --show | wc -l", "nproc", "free -b | head -2", "docker ps --format '{{.Names}} {{.Image}}'",
              "cd ~/ndd && git describe --tags && git rev-parse --short HEAD"]:
        lines.append(f"$ {c}\n{ssh(c)[1]}")
    if db == "milvus":
        lines.append("milvus mmap config (milvus.yaml in the container):\n" +
                     ssh("docker exec milvus-standalone sh -c 'grep -A6 \"^  mmap:\" /milvus/configs/milvus.yaml; "
                         "ls /milvus/configs/user.yaml 2>/dev/null && cat /milvus/configs/user.yaml'")[1])
    (RUN / db / "environment.txt").write_text("\n".join(lines) + "\n")


def run_db(db):
    coll = CONF[db][0]
    d = RUN / db
    d.mkdir(parents=True, exist_ok=True)
    if (d / "DONE").exists():
        log(f"===== {db}: done before - skipped")
        return True
    log(f"===== {db}: {CONF[db][2]}  collection {coll}")
    steps = {}
    try:
        stop_everything()
        isolate(db)
        wipe_test_data(db)            # leftovers of an interrupted attempt of THIS script only
        drop_caches()
        cgs = start_db(db)
        time.sleep(SETTLE_S)
        measure(db, coll, "baseline", cgs)

        s = Sampler(db, "load", cgs)
        try:
            steps["load"] = vdbb(db, "load", "load")
        finally:
            peak_load = s.stop()
        time.sleep(SETTLE_S)
        measure(db, coll, "after_load", cgs, {"sampled_peak_during_load": peak_load, "step": steps["load"]})
        environment(db, coll)

        steps["search_hot"] = vdbb(db, "search_hot", "search")
        time.sleep(30)
        measure(db, coll, "after_search_hot", cgs, {"step": steps["search_hot"]})

        stop_db(db)
        drop_caches()
        cgs = start_db(db)
        waited = ready_full(db, coll)
        log(f"  restarted, collection ready after {waited}s")
        time.sleep(SETTLE_S)
        measure(db, coll, "after_restart", cgs, {"ready_after_s": waited})

        s = Sampler(db, "steady", cgs)
        try:
            steps["steady"] = vdbb(db, "steady", "search")
            time.sleep(30)
            measure(db, coll, "steady", cgs, {"step": steps["steady"]})
            steps["steady_2"] = vdbb(db, "steady_2", "search")
        finally:
            peak_search = s.stop()
        time.sleep(30)
        measure(db, coll, "steady_2", cgs, {"step": steps["steady_2"], "sampled_peak_during_searches": peak_search})

        # disk last (Redis: forced save forks)
        disk = {}
        if db == "redis":
            ssh(f"docker exec redis redis-cli -a {cfg.REDIS_PASSWORD} --no-auth-warning SAVE", timeout=1800)
        path = {"endee": ENDEE_DATA, "vespa": f"/var/lib/docker/volumes/{VESPA_PROJECT}_vespa-var/_data"}.get(db, f"{DBB}/{db}/volumes")
        disk["data_folder"] = path
        disk["bytes"] = int((ssh(f"sudo du -sb {path} | cut -f1")[1] or "0").split()[0])
        (d / "disk.json").write_text(json.dumps(disk, indent=1))
        log(f"  disk {disk['bytes']/2**20:.1f} MiB ({path})")
        (d / "steps.json").write_text(json.dumps(steps, indent=1))
        ok = True
    except Exception as e:
        log(f"  {db} FAILED: {e!r}")
        (d / "steps.json").write_text(json.dumps(steps, indent=1))
        ok = False
    finally:
        try:
            stop_db(db)
            if ok and os.environ.get("RAM_KEEP_TEST_DATA") != "1":
                wipe_test_data(db)
                log(f"  {db}: test data deleted")
            restore(db)
        except Exception as e:
            log(f"  {db}: CLEANUP PROBLEM: {e!r} - run 'ram_disk.py restore' after checking")
            ok = False
    if ok:
        (d / "DONE").write_text(f"{dt.datetime.now():%F %T}\n")
    return ok


# ------------------------------------------------------------------------------------------------- main
def main():
    global RUN
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["run", "restore", "plan"])
    ap.add_argument("--dbs", default=" ".join(ALL_DBS))
    ap.add_argument("--run-id")
    ap.add_argument("--scale", choices=["1m", "10m"], default="1m")
    a = ap.parse_args()
    dbs = a.dbs.split()
    global SCALE, CASE_TYPE, N_DOCS, ENDEE_DATA, VESPA_PROJECT, READY_MULT, CONF
    SCALE = a.scale
    a.run_id = a.run_id or f"ram_{SCALE}"
    if SCALE == "10m":
        CASE_TYPE, N_DOCS, READY_MULT = "Performance768D10M", 10_000_000, 4
        ENDEE_DATA, VESPA_PROJECT = f"{cfg.NDD_DIR}/data_ram10m", "vespa_ram10m"
        CONF = {db: (c10[0], c10[1], c10[2], [*CONF[db][3], *(c10[3] or [])]) for db, c10 in CONF10.items()}
    if a.cmd == "plan":
        for db in dbs:
            coll, sub, desc, flags = CONF[db]
            print(f"{db:7s} {desc:55s} {coll}\n        vectordbbench {sub} {' '.join(str(f) for f in flags)} --collection-name {coll} ...")
        print(f"\nphases: baseline, after_load (+peak), after_search_hot, after_restart (cold), steady (PUBLISH), steady_2 (+peak)")
        return
    RUN = Path(cfg.RESULTS_DIR) / "ram_and_disk" / a.run_id
    RUN.mkdir(parents=True, exist_ok=True)
    if a.cmd == "restore":
        stop_everything()
        ssh(f"cd {DBB}/vespa && docker compose -p vespa_ram10m down >/dev/null 2>&1; true")
        for db in ALL_DBS:
            restore(db)
        return
    import fcntl
    lock = open(HERE / ".lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        sys.exit("another ram_disk.py run is active")
    # it stops every DB on the host: never while another benchmark is running
    busy = subprocess.run(["pgrep", "-af", "hybrid_msmarco[.]py|hybrid_quora[.]py|filters[.]sh|vectordbbench "],
                          capture_output=True, text=True).stdout.strip()
    if busy and os.environ.get("RAM_IGNORE_BUSY") != "1":
        sys.exit(f"another benchmark is running - not started:\n{busy}")
    log(f"##### RAM 1M run {a.run_id}: {dbs}")
    (RUN / "scale.txt").write_text(SCALE + "\n")
    results = {db: (run_db_10m(db) if SCALE == "10m" else run_db(db)) for db in dbs}
    log(f"##### finished: {results}")
    xpy = f"{cfg.XPY}"   # has openpyxl (the VectorDBBench venv has not)
    subprocess.run([xpy if os.path.exists(xpy) else PY, str(HERE / "ram_summary.py"), str(RUN)])
    sys.exit(0 if all(results.values()) else 1)


if __name__ == "__main__":
    main()
