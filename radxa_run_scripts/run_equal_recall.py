#!/usr/bin/env python3
"""
E3: compare the databases at EQUAL RECALL on the 1M collections (Cohere 1M, 768D, k=30).

For each database, one after another (only that database running on the Radxa):
  0. reboot   stop every database, sudo reboot, stop anything that started at boot (fresh RAM, page cache and
              zram swap for every database; --no-reboot skips it)
  1. data     restore the 1M collection from S3 (Milvus, Vespa, Endee) or load it fresh (Redis, Qdrant)
  Every search is the same search-only run as the benchmark scripts (serial + concurrent, built with their
  build_command); only ef and the concurrency change.
  2. ef       find the ef_search that gives recall 0.970-0.972, starting from START_EF. These probes are serial
              only (--search-serial --skip-search-concurrent): recall needs only the serial part:
              recall in the window -> keep; below -> raise; above -> lower; then halve the gap to the smallest
              ef with recall >= 0.970 (when no ef lands inside the window, that one is used and its recall shown)
  3. search   for each concurrency (2, 4, 8, 16, 24): REPS searches at that ef, then the next level.
              Each run = serial + concurrent (as in the benchmark scripts). Kept per level: the run with the best
              QPS, with its concurrent p99/p95/avg, serial p99/p95, recall and nDCG.
              Every run is saved. Before every search the board cools below 70 C (as in the benchmark scripts).
  4. cleanup  delete the collection / data folder (no sudo: through the database's API or a throw-away
              container running as root), stop the database, check the disk space is back

  Database  config (as the earlier 1M runs)           data                                    start ef
  milvus    HNSW M16 efc128, bfloat16                 S3 milvus_backups/milvus_1M_bfloat16.tar 235
  vespa     HNSW M16 efc128, bfloat16, default         S3 vespa_backups/vespa_1M_bfloat16.tar   230
  redis     HNSW M16 efc128, FLOAT16                  fresh load                               330
  qdrant    HNSW M16 efc128, turbo16 + turbo_2bit,     fresh load                               102
            full vectors in RAM like the other databases, quantization settings from the Qdrant script
            (always_ram, rescore, oversampling 2); --qdrant-on-disk keeps the full vectors on disk instead
  endee     HNSW M16 efc128, int16                    S3 endee_backups/backup_1M_int16.tar     118
                                                       (Endee's own restore API)

  python run_equal_recall.py --check                        checks everything, changes nothing
  python run_equal_recall.py                                all five, in the order above
  python run_equal_recall.py --dbs vespa endee              only these
  python run_equal_recall.py --dbs qdrant --start-ef qdrant=110
  python run_equal_recall.py --dbs milvus --skip-prepare    the 1M collection is already there (no restore/load)
  python run_equal_recall.py --keep-data                    do not delete the data after a database

Results: e3_equal_recall/e3_results.json (all databases run so far; a database run again replaces its entry) and
e3_equal_recall/e3_equal_recall.xlsx rebuilt from it after every step: "Equal recall" summary, "Throughput vs
Concurrency", "P99 vs Concurrency", "ef probes", "All runs". Log: ~/benchmark_logs/e3_equal_recall_<time>.log.

Needs, in the same folder: the five benchmark scripts (run_benchmark_with_ram_and_temp_with_sudo_reboot.py for
Endee, run_{milvus,vespa,redis,qdrant}_benchmark_with_ram_and_temp_with_sudo_reboot.py); the AWS CLI on this machine
(S3 restores stream S3 -> this machine -> ssh -> Radxa, nothing is written to either disk on the way);
ENDEE_TOKEN and REDIS_PASSWORD exported; passwordless `sudo sysctl` on the Radxa (Redis needs
vm.overcommit_memory=1 while it runs; the old value is put back afterwards); openpyxl. Run it inside tmux.
"""
import argparse
import glob
import json
import math
import os
import subprocess
import sys
import threading
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run_benchmark_with_ram_and_temp_with_sudo_reboot as eb  # noqa: E402  Endee
import run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot as mb  # noqa: E402
import run_qdrant_benchmark_with_ram_and_temp_with_sudo_reboot as qb  # noqa: E402
import run_redis_benchmark_with_ram_and_temp_with_sudo_reboot as rb  # noqa: E402
import run_vespa_benchmark_with_ram_and_temp_with_sudo_reboot as vb  # noqa: E402

# ============================================================
# SETTINGS
# ============================================================
S3_BASE = "s3://arn:aws:s3:us-east-1:787372716734:accesspoint/mithun/"
AWS_REGION = "us-east-1"
SIZE = "1M"
K = 30
RECALL_LOW, RECALL_HIGH = 0.970, 0.972
CONCURRENCIES = [2, 4, 8, 16, 24]
REPS = 4
CONC_DURATION = 30                      # seconds per concurrent search
EF_STEP = 1.2                           # raise / lower ef by this factor until recall crosses the target
MAX_PROBES = 20
MAX_EF = 2000
VDBB_RETRIES = 1                        # retry a failed VectorDBBench call once

MILVUS_DIR = "/home/radxa/milvus"
MILVUS_VOLUMES = MILVUS_DIR + "/volumes"
ENDEE_DIR = "~/endee"
ENDEE_DATA = "/home/radxa/data"
ENDEE_BACKUP_DIR = ENDEE_DATA + "/backups/radxa_benchmark"     # /data/backups/radxa_benchmark in the container
ENDEE_DELETED_DIR = ENDEE_DATA + "/deleted"
OTHER_CONTAINERS = ("vespa", "qdrant", "redis")                # started / stopped with docker start / stop

DBS = {
    "milvus": {"mod": mb, "name": "MILVUS", "dtype": "BFLOAT16", "ef_attr": "EF_SEARCH", "start_ef": 235,
               "args": ["--size", SIZE, "--vector-dtype", "bfloat16"],
               "source": "s3_tar", "s3_key": "milvus_backups/milvus_1M_bfloat16.tar"},
    "vespa": {"mod": vb, "name": "VESPA", "dtype": "BFLOAT16", "ef_attr": "EF_SEARCH", "start_ef": 230,
              "args": ["--size", SIZE, "--quantization", "bfloat16"],
              "source": "s3_tar", "s3_key": "vespa_backups/vespa_1M_bfloat16.tar"},
    "redis": {"mod": rb, "name": "REDIS", "dtype": "FLOAT16", "ef_attr": "EF_RUNTIME", "start_ef": 330,
              "args": ["--size", SIZE, "--vector-type", "FLOAT16"], "source": "load"},
    "qdrant": {"mod": qb, "name": "QDRANT", "dtype": "TURBO16 + TURBO_2BIT", "ef_attr": "EF_SEARCH", "start_ef": 102,
               "args": ["--size", SIZE, "--datatype", "turbo16", "--quantization", "turbo_2bit"],
               "source": "load"},
    "endee": {"mod": eb, "name": "ENDEE", "dtype": "INT16", "ef_attr": "EF_SEARCH", "start_ef": 118,
              "args": ["--size", SIZE, "--precision", "int16"],
              "source": "endee_backup", "s3_key": "endee_backups/backup_1M_int16.tar",
              "backup_name": "backup_1M_int16"},
}
ORDER = ["milvus", "vespa", "redis", "qdrant", "endee"]

OUT_DIR = os.path.join(HERE, "e3_equal_recall")
RESULTS_JSON = os.path.join(OUT_DIR, "e3_results.json")
XLSX = os.path.join(OUT_DIR, "e3_equal_recall.xlsx")
LOG_DIR = "~/benchmark_logs"
srv = eb                                  # server helpers (run_on_server, _ssh_cmd) are the same in every script
_LOG_FH = None


# ============================================================
# LOGGING
# ============================================================
def log(msg=""):
    eb.log(msg)                           # all scripts' log() write to the same terminal + log file


def set_log_file(fh):
    global _LOG_FH
    _LOG_FH = fh
    for m in (eb, mb, qb, rb, vb):
        m._LOG_FH = fh


class StepFailed(Exception):
    pass


def fail(msg):
    log(f"[ERROR] {msg}")
    raise StepFailed(msg)


def server(script, timeout=120):
    try:
        return srv.run_on_server(script + "\n", timeout=timeout)
    except Exception as e:  # noqa: BLE001
        fail(f"server command failed: {e}")


def server_quiet(script, timeout=120):
    try:
        return srv.run_on_server(script + "\n", timeout=timeout)
    except Exception as e:  # noqa: BLE001
        return f"(failed: {str(e).splitlines()[0]})"


# ============================================================
# RESULTS FILE
# ============================================================
def load_results():
    if os.path.exists(RESULTS_JSON):
        with open(RESULTS_JSON) as f:
            return json.load(f)
    return {}


def save_results(results):
    os.makedirs(OUT_DIR, exist_ok=True)
    tmp = RESULTS_JSON + ".tmp"
    with open(tmp, "w") as f:
        json.dump(results, f, indent=1)
    os.replace(tmp, RESULTS_JSON)
    try:
        write_workbook(results)
    except Exception as e:  # noqa: BLE001
        log(f"   [WARN] could not write the workbook: {e}")


# ============================================================
# S3 STREAMING (this machine has the AWS CLI; the Radxa does not)
# ============================================================
def s3_size(key):
    out = subprocess.run(["aws", "s3", "ls", S3_BASE + key, "--region", AWS_REGION],
                         capture_output=True, text=True, timeout=120)
    for line in out.stdout.splitlines():
        parts = line.split()
        if len(parts) >= 4 and parts[-1] == os.path.basename(key):
            return int(parts[2])
    return None


def tar_listing(key, lines=300):
    """First entries of a tar in S3 (stops the download as soon as enough names have been read)."""
    aws = subprocess.Popen(["aws", "s3", "cp", S3_BASE + key, "-", "--region", AWS_REGION],
                           stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    tar = subprocess.Popen(["tar", "-tf", "-"], stdin=aws.stdout, stdout=subprocess.PIPE,
                           stderr=subprocess.DEVNULL, text=True)
    aws.stdout.close()
    names = []
    for line in tar.stdout:
        names.append(line.strip())
        if len(names) >= lines:
            break
    for p in (tar, aws):
        try:
            p.kill()
        except Exception:  # noqa: BLE001
            pass
    return [n for n in names if n]


def extract_plan(names, anchor):
    """--strip-components so the contents of folder `anchor` (e.g. volumes, vespa-data) land directly in the
    target folder; entries without that folder are taken as already relative to it."""
    for n in names:
        parts = [p for p in n.split("/") if p not in ("", ".")]
        if anchor in parts:
            prefix = n.split("/")
            # count components up to and including anchor, keeping a leading "." as a component
            idx = prefix.index(anchor)
            return idx + 1
    return 0


def stream_s3_to_server(key, remote_cmd, timeout=7200):
    """aws s3 cp <key> - | ssh radxa <remote_cmd>; returns (aws exit, ssh exit, remote output)."""
    log(f"   streaming s3 {key} -> server: {remote_cmd[:140]}")
    aws = subprocess.Popen(["aws", "s3", "cp", S3_BASE + key, "-", "--region", AWS_REGION],
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    ssh = subprocess.Popen(srv._ssh_cmd() + [remote_cmd], stdin=aws.stdout, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, text=True)
    aws.stdout.close()
    try:
        out, _ = ssh.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        ssh.kill()
        aws.kill()
        fail(f"streaming {key} did not finish within {timeout}s")
    aws.wait(timeout=60)
    err = aws.stderr.read().decode("utf-8", "replace").strip() if aws.stderr else ""
    if err:
        log(f"   aws: {err.splitlines()[-1][:200]}")
    return aws.returncode, ssh.returncode, out or ""


def container_image(name):
    out = server(f"docker inspect -f '{{{{.Image}}}}' {name} 2>/dev/null || true").strip()
    return out or None


def compose_image(compose_dir, word):
    out = server(f"cd {compose_dir} && docker compose config --images 2>/dev/null | grep -m1 '{word}' || true")
    return out.strip() or None


def wipe_dir(host_dir, image):
    """Empties host_dir (the folder itself stays) from a throw-away container running as root: no sudo."""
    host_dir = host_dir.rstrip("/")
    if not host_dir.startswith("/home/radxa/") or host_dir.count("/") < 3:
        fail(f"refusing to wipe {host_dir!r}")
    out = server(f"mkdir -p {host_dir} 2>/dev/null; docker run --rm -u 0:0 --entrypoint sh -v {host_dir}:/w {image} "
                 "-c 'rm -rf /w/* /w/.[!.]* /w/..?* 2>/dev/null; ls -A /w | wc -l'", timeout=900)
    left = out.strip().splitlines()[-1] if out.strip() else "?"
    if left != "0":
        fail(f"{host_dir} not empty after wiping ({left} entries left)")
    log(f"   {host_dir} emptied")


def extract_s3_tar(key, target_dir, anchor, image):
    names = tar_listing(key)
    if not names:
        fail(f"could not list s3 {key}")
    strip = extract_plan(names, anchor)
    log(f"   {key}: first entry {names[0]!r}, extracting into {target_dir} with --strip-components={strip}")
    remote = (f"docker run --rm -i -u 0:0 --entrypoint sh -v {target_dir}:/t {image} -c "
              f"'tar -xf - -C /t --strip-components={strip} --numeric-owner --same-owner && echo EXTRACT_OK'")
    a, s, out = stream_s3_to_server(key, remote)
    if a != 0 or s != 0 or "EXTRACT_OK" not in out:
        fail(f"restoring {key} failed (aws exit {a}, ssh exit {s}): {out.strip()[-300:]}")
    log(f"   restored {key}: " + server_quiet(f"du -sh {target_dir} 2>/dev/null | cut -f1").strip())


# ============================================================
# DATABASE CONTROL
# ============================================================
def stop_all():
    log("   stopping every database container (nface containers are left alone)")
    server_quiet(f"(cd {ENDEE_DIR} && docker compose down) >/dev/null 2>&1; "
                 f"(cd {MILVUS_DIR} && docker compose down) >/dev/null 2>&1; "
                 f"docker stop -t 300 {' '.join(OTHER_CONTAINERS)} >/dev/null 2>&1; true", timeout=900)


def reboot_server():
    """sudo reboot, wait for the new boot, let it settle, stop any database that started at boot."""
    old = srv.server_boot_id()
    if not old:
        fail("cannot reach the server before the reboot")
    log("   sudo reboot")
    try:
        proc = subprocess.run(srv._ssh_cmd() + ["sudo -n reboot"], text=True, capture_output=True, timeout=60)
        err = (proc.stderr or "").lower()
        if "password" in err or "not allowed" in err or "may not run" in err:
            fail(f"sudo refused the reboot: {proc.stderr.strip()}")
    except subprocess.TimeoutExpired:
        pass
    start = time.time()
    time.sleep(20)
    while True:
        boot = srv.server_boot_id()
        if boot and boot != old:
            break
        if time.time() - start > 900:
            fail("the server did not come back within 900 s after the reboot")
        time.sleep(10)
    log(f"   server back after {time.time() - start:.0f}s; settling 60 s")
    time.sleep(60)
    stop_all()
    log("   " + server_quiet("free -h | grep -E 'Mem|Swap' | tr -s ' '").strip().replace("\n", " | "))


def run_waiter(fn, *args, **kwargs):
    """Calls a benchmark script's wait/check function; its fatal() exits, which becomes StepFailed here."""
    try:
        return fn(*args, **kwargs)
    except SystemExit as e:
        fail(f"{getattr(fn, '__name__', fn)} gave up ({e})")


def overcommit(value):
    out = server(f"sudo -n /usr/sbin/sysctl -w vm.overcommit_memory={value} 2>&1; cat /proc/sys/vm/overcommit_memory")
    log(f"   vm.overcommit_memory = {out.strip().splitlines()[-1]}")


def endee_api(method, path, body=None, timeout=120):
    import requests
    from endee import endee
    nd = endee.Endee(token=eb.TOKEN)
    nd.set_base_url(eb.BASE_URL)
    return requests.request(method, f"{nd.base_url}{path}", headers={"Authorization": nd.token},
                            json=body, timeout=timeout)


def http_json(method, url, timeout=120):
    import urllib.request
    req = urllib.request.Request(url, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read().decode() or "{}"
        return resp.status, json.loads(body)


# ---------- per-database: start, prepare, count, cleanup ----------
def start_db(db):
    if db == "milvus":
        server(f"cd {MILVUS_DIR} && docker compose up -d 2>&1", timeout=600)
        run_waiter(mb.wait_for_milvus)
    elif db == "vespa":
        server("docker start vespa 2>&1", timeout=300)
        run_waiter(vb.wait_for_vespa, timeout=3600)
    elif db == "redis":
        server("docker start redis 2>&1", timeout=300)
        run_waiter(rb.wait_for_redis)
    elif db == "qdrant":
        server("docker start qdrant 2>&1", timeout=300)
        run_waiter(qb.wait_for_qdrant)
    elif db == "endee":
        server(f"cd {ENDEE_DIR} && docker compose up -d 2>&1", timeout=600)
        run_waiter(eb.wait_for_endee)


def count_vectors(db):
    if db == "milvus":
        return mb.collection_rows()[0]
    if db == "vespa":
        return vb.vespa_document_count()[0]
    if db == "redis":
        return rb.index_status()[0]
    if db == "qdrant":
        try:
            _, data = http_json("GET", f"{qb.QDRANT_URL}/collections/{qb.COLLECTION_NAME}", timeout=60)
            return (data.get("result") or {}).get("points_count")
        except Exception:  # noqa: BLE001
            return None
    if db == "endee":
        return eb.collection_status()[1]
    return None


def expected_count(db):
    return DBS[db]["mod"].DATASET_SIZE


def prepare_db(db, info):
    """Gets the 1M collection in place and the database running. Returns a short description of the source."""
    cfg = DBS[db]
    if db == "milvus":
        img = compose_image(MILVUS_DIR, "milvusdb/milvus")
        if not img:
            fail("could not find the Milvus image from the compose file")
        server(f"cd {MILVUS_DIR} && docker compose down 2>&1", timeout=600)
        wipe_dir(MILVUS_VOLUMES, img)
        extract_s3_tar(cfg["s3_key"], MILVUS_VOLUMES, "volumes", img)
        start_db(db)
        names = mb.list_collections() or []
        if mb.COLLECTION_NAME not in names:
            fail(f"{mb.COLLECTION_NAME} not in Milvus after the restore (found: {', '.join(names) or 'none'})")
        run_waiter(mb.ensure_loaded)
        return f"restored from s3 {cfg['s3_key']}"
    if db == "vespa":
        img = container_image("vespa")
        if not img:
            fail("container 'vespa' not found")
        server("docker stop -t 600 vespa 2>&1 || true", timeout=900)
        wipe_dir(vb.VESPA_DATA_DIR, img)
        extract_s3_tar(cfg["s3_key"], vb.VESPA_DATA_DIR, os.path.basename(vb.VESPA_DATA_DIR), img)
        start_db(db)
        log("   waiting until Vespa holds all documents (it replays its transaction log if the backup was not "
            "flushed)")
        start = time.time()
        while True:
            n = count_vectors(db)
            if n == expected_count(db):
                break
            if time.time() - start > 5400:
                fail(f"Vespa holds {n} documents after 90 min, expected {expected_count(db):,}")
            time.sleep(30)
        log(f"   Vespa ready with {n:,} documents after {time.time() - start:.0f}s")
        return f"restored from s3 {cfg['s3_key']}"
    if db == "redis":
        img = container_image("redis")
        server("docker stop -t 300 redis 2>&1 || true", timeout=600)
        wipe_dir(rb.REDIS_DATA_DIR, img)          # no leftover snapshot (the 3M attempt) is loaded at start
        overcommit(1)
        start_db(db)
        load_with_script(db)
        run_waiter(rb.wait_until_indexed)
        return "fresh load"
    if db == "qdrant":
        start_db(db)
        for name in qb.list_collections() or []:
            log(f"   deleting leftover Qdrant collection {name} (it would take RAM)")
            http_json("DELETE", f"{qb.QDRANT_URL}/collections/{name}", timeout=600)
        load_with_script(db)
        run_waiter(qb.wait_for_green)
        return "fresh load"
    if db == "endee":
        start_db(db)
        name = eb.COLLECTION_NAME
        if eb.collection_status()[0]:
            log(f"   {name} already exists in Endee: deleting it first (the restore needs a free name)")
            endee_delete(name)
        key, backup = cfg["s3_key"], cfg["backup_name"]
        size = s3_size(key)
        dest = f"{ENDEE_BACKUP_DIR}/{backup}.tar"
        have = server(f"stat -c %s {dest} 2>/dev/null || echo 0").strip().splitlines()[-1]
        if size and have == str(size):
            log(f"   {backup}.tar already on the server with the right size ({have} bytes): not copying again")
        else:
            remote = f"mkdir -p {ENDEE_BACKUP_DIR} && cat > {dest}.part && mv {dest}.part {dest} && stat -c %s {dest}"
            a, s, out = stream_s3_to_server(key, remote)
            got = out.strip().splitlines()[-1] if out.strip() else "?"
            if a != 0 or s != 0 or (size and got != str(size)):
                fail(f"copying {key} failed (aws {a}, ssh {s}, {got} of {size} bytes)")
            log(f"   {backup}.tar copied ({got} bytes)")
        listed = endee_api("GET", "/backup")
        if backup not in listed.text:
            # Endee registers a tar it did not make itself only when it starts ("reconcile: registered
            # orphaned tar as local-only"), so restart it and look again.
            log("   Endee does not list the backup yet: restarting it so it registers the tar")
            server(f"cd {ENDEE_DIR} && docker compose restart endee 2>&1", timeout=600)
            run_waiter(eb.wait_for_endee)
            start = time.time()
            while True:
                listed = endee_api("GET", "/backup")
                if backup in listed.text:
                    break
                if time.time() - start > 180:
                    reconcile = server(f"cd {ENDEE_DIR} && docker compose logs endee 2>&1 | "
                                       f"grep -i -E 'reconcile|backup' | tail -5")
                    fail(f"Endee still does not list {backup} after a restart: HTTP {listed.status_code} "
                         f"{listed.text[:300]}\n{reconcile}")
                time.sleep(10)
        log(f"   Endee lists {backup}")
        resp = endee_api("POST", f"/backup/{backup}/restore", {"target_collection_name": name})
        log(f"   restore request: HTTP {resp.status_code} {resp.text[:200]}")
        if resp.status_code not in (200, 202):
            fail("Endee refused the restore")
        start, quiet = time.time(), 0
        while True:
            time.sleep(15)
            st = endee_api("GET", "/status/restore")
            text = st.text[:300]
            try:
                status = str(st.json().get("status", "")).lower()
            except Exception:  # noqa: BLE001
                status = ""
            if status and status != "running":
                log(f"   restore finished: {text}")
                if status in ("failed", "error"):
                    fail(f"Endee's restore failed: {text}")
                break
            if not status:
                quiet += 1
                if quiet >= 4:
                    log(f"   restore status unclear ({text}); checking the collection")
                    break
            if time.time() - start > 3600:
                fail(f"restore still running after 60 min: {text}")
        n = count_vectors(db)
        if n != expected_count(db):
            fail(f"{name} has {n} vectors after the restore, expected {expected_count(db):,}")
        try:
            d = endee_api("DELETE", f"/backup/{backup}")
            log(f"   DELETE /backup/{backup}: HTTP {d.status_code} {d.text[:120]}")
        except Exception as e:  # noqa: BLE001
            log(f"   DELETE /backup/{backup} failed ({e}); removing the file only")
        server_quiet(f"rm -f {dest}")
        log(f"   {name} restored: {n:,} vectors; backup copy removed from the server")
        return f"restored from s3 {key} (Endee restore API)"
    fail(f"unknown database {db}")


def endee_delete(name):
    resp = endee_api("DELETE", f"/collection/{name}", timeout=600)
    log(f"   DELETE /collection/{name}: HTTP {resp.status_code}")
    time.sleep(3)
    if eb.collection_status()[0]:
        fail(f"{name} still exists after DELETE")
    server_quiet(f"[ -d {ENDEE_DELETED_DIR} ] && rm -rf {ENDEE_DELETED_DIR}/* {ENDEE_DELETED_DIR}/.[!.]* 2>/dev/null; true")


def load_with_script(db):
    mod = DBS[db]["mod"]
    label = f"e3_{db}_{SIZE}_load"
    log(f"   loading {mod.DATASET_SIZE:,} vectors into {mod.COLLECTION_NAME} with the benchmark script's settings")
    try:
        metrics, _ = mod.run_stage("load", True, getattr(mod, "TEMP_SAMPLE_INTERVAL_LOAD", 300), label)
    except SystemExit as e:
        fail(f"load failed ({e})")
    log(f"   load_duration = {metrics.get('load_duration')} s")
    return metrics.get("load_duration")


def cleanup_db(db, prev_overcommit):
    log(f"[{db}] cleanup: deleting the data and stopping the database")
    try:
        if db == "milvus":
            img = compose_image(MILVUS_DIR, "milvusdb/milvus")
            server(f"cd {MILVUS_DIR} && docker compose down 2>&1", timeout=600)
            wipe_dir(MILVUS_VOLUMES, img)
        elif db == "vespa":
            img = container_image("vespa")
            server("docker stop -t 600 vespa 2>&1 || true", timeout=900)
            wipe_dir(vb.VESPA_DATA_DIR, img)
        elif db == "redis":
            img = container_image("redis")
            server("docker stop -t 300 redis 2>&1 || true", timeout=600)
            wipe_dir(rb.REDIS_DATA_DIR, img)
            if prev_overcommit is not None:
                overcommit(prev_overcommit)
        elif db == "qdrant":
            try:
                http_json("DELETE", f"{qb.QDRANT_URL}/collections/{qb.COLLECTION_NAME}", timeout=600)
                log(f"   deleted Qdrant collection {qb.COLLECTION_NAME}")
            except Exception as e:  # noqa: BLE001
                log(f"   [WARN] could not delete {qb.COLLECTION_NAME}: {e}")
            server("docker stop -t 300 qdrant 2>&1 || true", timeout=600)
        elif db == "endee":
            endee_delete(eb.COLLECTION_NAME)
            server(f"cd {ENDEE_DIR} && docker compose down 2>&1", timeout=600)
    except StepFailed as e:
        log(f"   [WARN] cleanup of {db} incomplete: {e}")
    log("   " + server_quiet("df -h / | tail -1").strip())


# ============================================================
# SEARCHES
# ============================================================
def run_vdbb(db, ef, conc, label, serial_only=False):
    """One search-only run, exactly as the benchmark script runs it (serial + concurrent at `conc` clients).
    serial_only: --skip-search-concurrent (recall, nDCG, serial latency only; used for the ef probes).
    Returns VectorDBBench's metrics, or None if it failed twice."""
    cfg = DBS[db]
    mod = cfg["mod"]
    setattr(mod, cfg["ef_attr"], ef)
    mod.CONCURRENCY = conc
    mod.CONCURRENCY_DURATION = CONC_DURATION
    mod.K = K
    cmd = list(mod.build_command(False, label))           # the benchmark script's own search-only command
    if serial_only:
        cmd = [("--skip-search-concurrent" if a == "--search-concurrent" else a) for a in cmd]
    env = {**os.environ, "NUM_PER_BATCH": str(mod.NUM_PER_BATCH), "DATASET_LOCAL_DIR": mod.DATASET_LOCAL_DIR,
           "PYTHONUNBUFFERED": "1"}
    rdir = mod.results_dir()
    pattern = os.path.join(rdir, "**", "*.json")
    for attempt in range(1 + VDBB_RETRIES):
        before = set(glob.glob(pattern, recursive=True))
        proc = subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        pump = threading.Thread(target=mod._pump, args=(proc.stdout,), daemon=True)
        pump.start()
        proc.wait()
        pump.join(timeout=30)
        time.sleep(2)
        new = set(glob.glob(pattern, recursive=True)) - before
        if proc.returncode == 0 and new:
            with open(max(new, key=os.path.getmtime)) as f:
                return json.load(f)["results"][0]["metrics"]
        log(f"   [WARN] {label}: VectorDBBench exit {proc.returncode}, {len(new)} result file(s)"
            + ("; retrying" if attempt < VDBB_RETRIES else ""))
        time.sleep(20)
    return None


def first(v):
    return (v[0] if v else None) if isinstance(v, list) else v


def cool(db):
    t, waited, ok = DBS[db]["mod"].cool_down()
    return (round(t["max_c"], 1) if t else None), waited, ok


PROBE_CONCURRENCY = 16


def probe(db, ef, entry):
    temp, _, _ = cool(db)
    m = run_vdbb(db, ef, PROBE_CONCURRENCY, f"e3_{db}_{SIZE}_ef{ef}_probe", serial_only=True)
    if m is None:
        fail(f"probe at ef={ef} failed")
    row = {"ef": ef, "recall": m.get("recall"), "ndcg": m.get("ndcg"),
           "serial_p99_s": m.get("serial_latency_p99"), "serial_p95_s": m.get("serial_latency_p95"),
           "temp_start_c": temp, "time": datetime.now().strftime("%H:%M:%S")}
    entry["probes"].append(row)
    log(f"   probe ef={ef}: recall {row['recall']}  nDCG {row['ndcg']}")
    return row["recall"]


def find_ef(db, start_ef, entry, results):
    """Smallest ef with recall >= RECALL_LOW, accepting the first ef that lands in [LOW, HIGH]."""
    seen = {}
    lo_bad, hi_good = None, None          # largest ef below target, smallest ef at/above target
    ef = max(K, start_ef)
    for _ in range(MAX_PROBES):
        if ef not in seen:
            seen[ef] = probe(db, ef, entry)
            save_results(results)
        r = seen[ef]
        if r is None:
            fail(f"no recall at ef={ef}")
        if RECALL_LOW <= r <= RECALL_HIGH:
            return ef, r, "in window"
        if r < RECALL_LOW:
            lo_bad = ef if lo_bad is None else max(lo_bad, ef)
        else:
            hi_good = ef if hi_good is None else min(hi_good, ef)
        if lo_bad is not None and hi_good is not None:
            if hi_good - lo_bad <= 1:
                return hi_good, seen[hi_good], "smallest ef with recall >= target (no ef inside the window)"
            ef = (lo_bad + hi_good) // 2
        elif hi_good is None:              # only below target so far: raise
            ef = min(MAX_EF, max(ef + 1, math.ceil(ef * EF_STEP)))
            if ef == MAX_EF and ef in seen:
                fail(f"recall stays below {RECALL_LOW} up to ef={MAX_EF}")
        else:                              # only above target so far: lower
            if ef <= K:
                return ef, r, f"recall >= target already at the lowest ef (k={K})"
            ef = max(K, min(ef - 1, math.floor(ef / EF_STEP)))
    if hi_good is not None:
        return hi_good, seen[hi_good], f"stopped after {MAX_PROBES} probes"
    fail(f"no ef reached recall {RECALL_LOW} in {MAX_PROBES} probes")


def run_db(db, args, results, run_meta):
    cfg = DBS[db]
    mod = cfg["mod"]
    mod.apply_settings(mod.parse_args(cfg["args"] + ["--search-only"]))
    start_ef = args.start_ef.get(db, cfg["start_ef"])
    entry = {"db": cfg["name"], "dtype": cfg["dtype"], "collection": mod.COLLECTION_NAME, "k": K,
             "start_ef": start_ef, "status": "running", "started": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
             "probes": [], "conc": [], "source": None, "ef": None, "ef_recall": None,
             "ef_note": None, **run_meta}
    old = results.get(db) if args.resume else None
    resumed = bool(old and old.get("ef"))
    if resumed:
        done_rows = [r for r in old.get("conc", []) if r.get("ok")]
        entry.update(probes=old.get("probes", []), ef=old["ef"], ef_recall=old.get("ef_recall"),
                     ef_note=old.get("ef_note"), conc=done_rows, started=old.get("started") or entry["started"],
                     resumed_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    results[db] = entry
    save_results(results)
    prev_overcommit = None
    log("=" * 70)
    log(f"[{db}] {cfg['name']} {cfg['dtype']} | collection {mod.COLLECTION_NAME} | start ef {start_ef}")
    try:
        stop_all()
        if not args.no_reboot:
            log(f"[{db}] 0/4 reboot for a clean start")
            reboot_server()
        if db == "redis":
            prev_overcommit = server("cat /proc/sys/vm/overcommit_memory").strip()
        if args.skip_prepare:
            if db == "redis":
                overcommit(1)
            start_db(db)
            entry["source"] = "already there (--skip-prepare)"
        else:
            log(f"[{db}] 1/4 getting the {SIZE} collection in place")
            entry["source"] = prepare_db(db, entry)
        n = count_vectors(db)
        if n != expected_count(db):
            fail(f"{mod.COLLECTION_NAME} holds {n} vectors, expected {expected_count(db):,}")
        log(f"   {mod.COLLECTION_NAME}: {n:,} vectors")
        save_results(results)

        if resumed:
            ef, rec = entry["ef"], entry["ef_recall"]
            log(f"[{db}] 2/4 resuming: keeping ef={ef} (recall {rec}) and {len(entry['conc'])} finished runs")
        else:
            log(f"[{db}] 2/4 finding ef for recall {RECALL_LOW:.3f}-{RECALL_HIGH:.3f} (k={K})")
            ef, rec, note = find_ef(db, start_ef, entry, results)
            entry.update(ef=ef, ef_recall=rec, ef_note=note)
            log(f"   chosen ef={ef}: recall {rec} ({note})")
        save_results(results)

        log(f"[{db}] 3/4 searches at ef={ef}: {', '.join(map(str, CONCURRENCIES))} clients, x{REPS} each")
        done = {(r["concurrency"], r["rep"]) for r in entry["conc"] if r.get("ok")}
        for c in CONCURRENCIES:
            for i in range(1, REPS + 1):
                if (c, i) in done:
                    log(f"   c={c} rep {i}: already done, skipping")
                    continue
                temp, waited, cooled = cool(db)
                m = run_vdbb(db, ef, c, f"e3_{db}_{SIZE}_ef{ef}_c{c}_r{i}") or {}
                row = {"concurrency": c, "rep": i, "ok": bool(m), "temp_start_c": temp, "cooldown_s": waited,
                       "qps": first(m.get("conc_qps_list")) or m.get("qps"),
                       "p99_s": first(m.get("conc_latency_p99_list")),
                       "p95_s": first(m.get("conc_latency_p95_list")),
                       "avg_s": first(m.get("conc_latency_avg_list")),
                       "recall": m.get("recall"), "ndcg": m.get("ndcg"),
                       "serial_p99_s": m.get("serial_latency_p99"), "serial_p95_s": m.get("serial_latency_p95")}
                entry["conc"].append(row)
                log(f"   c={c} rep {i}: QPS {row['qps']}  p99 {row['p99_s']}  recall {row['recall']}")
                save_results(results)
        entry["status"] = "OK"
    except StepFailed as e:
        entry["status"] = f"FAILED: {e}"
    except Exception as e:  # noqa: BLE001
        entry["status"] = f"FAILED (unexpected): {e}"
        log(f"[ERROR] {e}")
    finally:
        entry["finished"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        save_results(results)
        if args.keep_data:
            log(f"[{db}] 4/4 keeping the data (--keep-data)")
            if db == "redis" and prev_overcommit is not None:
                log(f"   note: vm.overcommit_memory left at 1 (was {prev_overcommit})")
        else:
            log(f"[{db}] 4/4 cleanup")
            cleanup_db(db, prev_overcommit)
    log(f"[{db}] {entry['status']}")
    return entry["status"] == "OK"


# ============================================================
# SUMMARY
# ============================================================
def best_conc(entry, c):
    rows = [r for r in entry.get("conc", []) if r["concurrency"] == c and r.get("qps")]
    return max(rows, key=lambda r: r["qps"]) if rows else None


def best_serial(entry):
    """Recall / nDCG / serial latency of the best-QPS run at 16 clients (the standard concurrency)."""
    return best_conc(entry, 16) or next((best_conc(entry, c) for c in CONCURRENCIES if best_conc(entry, c)), None)


def ms(v):
    return None if v is None else round(v * 1000, 2)


def write_workbook(results):
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill

    font, bold = Font(name="Arial", size=11), Font(name="Arial", size=11, bold=True)
    head_font, head_fill = Font(name="Arial", size=11, bold=True, color="FFFFFF"), PatternFill("solid", start_color="3D6B52")

    def header(ws, row, names):
        for col, name in enumerate(names, start=1):
            c = ws.cell(row, col, name)
            c.font, c.fill = head_font, head_fill
            ws.column_dimensions[c.column_letter].width = max(14, len(name) + 2)

    def put(ws, row, values):
        for col, v in enumerate(values, start=1):
            ws.cell(row, col, v).font = font

    entries = [results[d] for d in ORDER if d in results] + [v for k, v in results.items() if k not in ORDER]
    wb = Workbook()
    ws = wb.active
    ws.title = "Equal recall"
    ws.cell(1, 1, f"E3 equal recall, {SIZE}, k={K}, target recall {RECALL_LOW:.3f}-{RECALL_HIGH:.3f}, best of {REPS} "
                  f"runs per concurrency (p99 from that same run; recall, nDCG and serial latency from the best "
                  f"16-client run)").font = Font(name="Arial", size=13, bold=True)
    cols = (["Database", "Vector Data Type", "ef_search", "Recall", "nDCG", "Serial p95 (ms)", "Serial p99 (ms)"]
            + [f"QPS @{c}" for c in CONCURRENCIES] + [f"p99 @{c} (ms)" for c in CONCURRENCIES]
            + ["ef note", "Data", "Status"])
    header(ws, 3, cols)
    for i, e in enumerate(entries, start=4):
        s = best_serial(e) or {}
        vals = [e["db"], e["dtype"], e.get("ef"), s.get("recall", e.get("ef_recall")), s.get("ndcg"),
                ms(s.get("serial_p95_s")), ms(s.get("serial_p99_s"))]
        vals += [round(b["qps"], 2) if (b := best_conc(e, c)) else None for c in CONCURRENCIES]
        vals += [ms(b["p99_s"]) if (b := best_conc(e, c)) else None for c in CONCURRENCIES]
        vals += [e.get("ef_note"), e.get("source"), e.get("status")]
        put(ws, i, vals)

    for title, value_name, getter in (("Throughput vs Concurrency", "QPS", lambda b: round(b["qps"], 4)),
                                      ("P99 vs Concurrency", "Latency (p99) in ms", lambda b: ms(b["p99_s"]))):
        sh = wb.create_sheet(title)
        sh.cell(1, 1, f"{title} (at ~97% recall, best of {REPS})").font = bold
        header(sh, 3, ["Database", "Vector Data Type", "Concurrency", value_name, "ef_search"])
        r = 4
        for e in entries:
            for n, c in enumerate(CONCURRENCIES):
                b = best_conc(e, c)
                put(sh, r, [e["db"] if n == 0 else None, e["dtype"] if n == 0 else None, c,
                            getter(b) if b else None, e.get("ef")])
                r += 1

    sh = wb.create_sheet("Best runs")
    sh.cell(1, 1, f"Best-QPS run of each concurrency level (of {REPS}), all its numbers").font = bold
    header(sh, 3, ["Database", "Vector Data Type", "ef_search", "Concurrency", "QPS", "Concurrent p99 (ms)",
                   "Concurrent p95 (ms)", "Concurrent avg (ms)", "Serial p99 (ms)", "Serial p95 (ms)", "Recall",
                   "nDCG", "Rep", "Temp at start (C)"])
    r = 4
    for e in entries:
        for n, c in enumerate(CONCURRENCIES):
            b = best_conc(e, c) or {}
            put(sh, r, [e["db"] if n == 0 else None, e["dtype"] if n == 0 else None, e.get("ef"), c,
                        round(b["qps"], 4) if b.get("qps") else None, ms(b.get("p99_s")), ms(b.get("p95_s")),
                        ms(b.get("avg_s")), ms(b.get("serial_p99_s")), ms(b.get("serial_p95_s")), b.get("recall"),
                        b.get("ndcg"), b.get("rep"), b.get("temp_start_c")])
            r += 1

    sh = wb.create_sheet("ef probes")
    header(sh, 1, ["Database", "ef", "Recall", "nDCG", "Serial p99 (ms)", "Serial p95 (ms)", "Temp at start (C)",
                   "Time"])
    r = 2
    for e in entries:
        for p in e.get("probes", []):
            put(sh, r, [e["db"], p["ef"], p["recall"], p["ndcg"], ms(p["serial_p99_s"]), ms(p["serial_p95_s"]),
                        p["temp_start_c"], p["time"]])
            r += 1

    sh = wb.create_sheet("All runs")
    header(sh, 1, ["Database", "ef", "Kind", "Concurrency", "Rep", "OK", "QPS", "p99 (ms)", "p95 (ms)", "avg (ms)",
                   "Recall", "nDCG", "Serial p99 (ms)", "Serial p95 (ms)", "Temp at start (C)", "Cool-down wait (s)",
                   "Best of its level"])
    r = 2
    for e in entries:
        for c_row in e.get("conc", []):
            put(sh, r, [e["db"], e.get("ef"), "search", c_row["concurrency"], c_row["rep"], c_row["ok"],
                        c_row["qps"], ms(c_row["p99_s"]), ms(c_row["p95_s"]), ms(c_row["avg_s"]), c_row.get("recall"),
                        c_row.get("ndcg"), ms(c_row.get("serial_p99_s")), ms(c_row.get("serial_p95_s")),
                        c_row["temp_start_c"], c_row["cooldown_s"],
                        "yes" if c_row is best_conc(e, c_row["concurrency"]) else None])
            r += 1
    for sheet in wb.worksheets:
        sheet.column_dimensions["A"].width = 16
    os.makedirs(OUT_DIR, exist_ok=True)
    tmp = XLSX + ".tmp.xlsx"
    wb.save(tmp)
    os.replace(tmp, XLSX)


# ============================================================
# CHECK
# ============================================================
def run_check(dbs):
    problems = []

    def report(ok, msg):
        log(("   ok   " if ok else "   [PROBLEM] ") + msg)
        if not ok:
            problems.append(msg)

    log("General:")
    try:
        t = srv.measure_temp()
        report(True, f"ssh to {srv.SERVER_SSH} works; hottest sensor {t['max_c']:.1f}C")
    except Exception as e:  # noqa: BLE001
        report(False, f"cannot reach the server or read its temperature: {e}")
        return problems
    try:
        import openpyxl  # noqa: F401
        report(True, "openpyxl installed")
    except ImportError:
        report(False, "openpyxl missing: pip install openpyxl")
    try:
        aws_ok = subprocess.run(["aws", "--version"], capture_output=True, timeout=30).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        aws_ok = False
    report(aws_ok, "AWS CLI on this machine")
    report("SUDO_OK" in server_quiet("sudo -n -l reboot >/dev/null 2>&1 && echo SUDO_OK"),
           "passwordless sudo reboot on the server")
    log("   " + server_quiet("df -h / | tail -1").strip())
    log("   containers: " + server_quiet("docker ps -a --format '{{.Names}}={{.Status}}' | tr '\\n' ' '").strip())
    for db in dbs:
        cfg = DBS[db]
        mod = cfg["mod"]
        log(f"{db} ({cfg['name']} {cfg['dtype']}, start ef {cfg['start_ef']}):")
        try:
            mod.apply_settings(mod.parse_args(cfg["args"] + ["--search-only"]))
        except SystemExit as e:
            report(False, f"benchmark script settings: {e}")
            continue
        log(f"   collection {mod.COLLECTION_NAME}, dataset {mod.DATASET_NAME}")
        try:
            mod.check_dataset(fail=False)
        except Exception as e:  # noqa: BLE001
            log(f"   dataset check error: {e}")
        report(mod.dataset_folder() is not None, f"dataset {mod.DATASET_NAME} found on this machine")
        if cfg.get("s3_key") and aws_ok:
            size = s3_size(cfg["s3_key"])
            report(size is not None, f"s3 {cfg['s3_key']}" + (f": {size / 1024**3:.2f} GiB" if size else " not found"))
        if db == "milvus":
            img = server_quiet(f"cd {MILVUS_DIR} && docker compose config --images 2>/dev/null | grep -m1 milvusdb/milvus").strip()
            report(bool(img) and "failed" not in img, f"Milvus compose image: {img}")
            if img and "failed" not in img:
                tar = server_quiet(f"docker run --rm --entrypoint sh {img} -c 'command -v tar'").strip()
                report(tar.startswith("/"), f"tar in the Milvus image: {tar}")
            n_mount = server_quiet(f"grep -c user.yaml {MILVUS_DIR}/docker-compose.yml || true").strip()
            report(n_mount == "0", "Milvus compose file has no user.yaml mount (default config, as the 1M backup)")
        if db in ("vespa", "qdrant", "redis"):
            img = server_quiet(f"docker inspect -f '{{{{.Image}}}}' {db} 2>/dev/null").strip()
            report(bool(img) and "failed" not in img, f"container '{db}' exists ({img[:19]})")
            if db == "vespa" and img and "failed" not in img:
                tar = server_quiet(f"docker run --rm --entrypoint sh {img} -c 'command -v tar'").strip()
                report(tar.startswith("/"), f"tar in the Vespa image: {tar}")
        if db == "redis":
            report(bool(rb.REDIS_PASSWORD), "REDIS_PASSWORD exported")
            ok = "SYSCTL_OK" in server_quiet("sudo -n -l /usr/sbin/sysctl >/dev/null 2>&1 && echo SYSCTL_OK")
            report(ok, "passwordless sudo sysctl (for vm.overcommit_memory)")
            mounts = server_quiet("docker inspect -f '{{range .Mounts}}{{.Source}} {{end}}' redis").strip()
            report(rb.REDIS_DATA_DIR in mounts, f"redis data folder {rb.REDIS_DATA_DIR} is its /data mount ({mounts})")
        if db == "endee":
            report(not eb.TOKEN.startswith("<"), "ENDEE_TOKEN exported")
            ok = "COMPOSE_OK" in server_quiet(f"cd {ENDEE_DIR} && docker compose config --services >/dev/null 2>&1 && echo COMPOSE_OK")
            report(ok, f"Endee compose file in {ENDEE_DIR}")
            env = server_quiet(f"cd {ENDEE_DIR} && docker compose config 2>/dev/null | grep -E 'NDD_VECTOR_CACHE' || true")
            log("   " + " | ".join(line.strip() for line in env.splitlines() if line.strip()))
            report("MAX_MEM" not in env, "Endee runs with the default cache ceiling (no NDD_VECTOR_CACHE_MAX_MEM_PERCENT)")
            mount = server_quiet(f"mount | grep -c '{ENDEE_BACKUP_DIR}' || true").strip()
            log(f"   backups folder {ENDEE_BACKUP_DIR}" + (" (bind-mounted elsewhere)" if mount not in ("0", "") else ""))
    log("")
    log("Check finished: " + ("everything OK" if not problems else f"{len(problems)} problem(s)"))
    return problems


# ============================================================
# MAIN
# ============================================================
def main():
    p = argparse.ArgumentParser(description="E3 equal-recall comparison on the 1M collections (see the top).")
    p.add_argument("--dbs", nargs="+", default=ORDER, type=str.lower, choices=ORDER,
                   help="databases to run, in this order (default: %(default)s)")
    p.add_argument("--start-ef", nargs="*", default=[], metavar="DB=EF", help="override a start ef, e.g. qdrant=110")
    p.add_argument("--qdrant-on-disk", action="store_true",
                   help="Qdrant: full vectors on disk instead of in RAM (the turbo_2bit copy is in RAM either way)")
    p.add_argument("--no-reboot", action="store_true", help="do not reboot the server before each database")
    p.add_argument("--skip-prepare", action="store_true", help="the 1M collection is already in place")
    p.add_argument("--resume", action="store_true",
                   help="continue an interrupted database: keep its ef and finished runs from e3_results.json, run only the missing ones")
    p.add_argument("--keep-data", action="store_true", help="do not delete the data after each database")
    p.add_argument("--stop-on-error", action="store_true", help="stop at the first failed database")
    p.add_argument("--check", action="store_true", help="check everything, change nothing")
    args = p.parse_args()
    try:
        args.start_ef = {k.lower(): int(v) for k, v in (x.split("=") for x in args.start_ef)}
    except ValueError:
        sys.exit("--start-ef takes DB=EF pairs, e.g. qdrant=110")
    sys.stdout.reconfigure(line_buffering=True)
    if args.qdrant_on_disk:
        DBS["qdrant"]["args"] = DBS["qdrant"]["args"] + ["--on-disk"]
        DBS["qdrant"]["dtype"] = "TURBO16 + TURBO_2BIT (on disk)"

    if args.check:
        sys.exit(1 if run_check(args.dbs) else 0)

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_path = os.path.expanduser(os.path.join(LOG_DIR, f"e3_equal_recall_{stamp}.log"))
    os.makedirs(os.path.dirname(log_path), exist_ok=True)
    set_log_file(open(log_path, "a", encoding="utf-8"))
    log(f"E3 equal recall | {SIZE} k={K} | recall {RECALL_LOW:.3f}-{RECALL_HIGH:.3f} | concurrency "
        f"{CONCURRENCIES} x{REPS} | {', '.join(args.dbs)} | log {log_path}")
    results = load_results()
    run_meta = {"run_stamp": stamp, "log": log_path}
    start = time.time()
    for db in args.dbs:
        ok = run_db(db, args, results, run_meta)
        if not ok and args.stop_on_error:
            log("--stop-on-error: stopping")
            break
    log("=" * 70)
    log(f"Finished in {(time.time() - start) / 3600:.1f} h")
    for db in args.dbs:
        e = results.get(db, {})
        b16 = best_conc(e, 16) if e else None
        log(f"   {db:<7} ef={e.get('ef')} recall={e.get('ef_recall')} QPS@16={b16['qps'] if b16 else None} "
            f"| {e.get('status')}")
    log(f"Workbook: {XLSX}")
    log(f"Results:  {RESULTS_JSON}")


if __name__ == "__main__":
    main()