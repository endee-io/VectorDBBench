#!/usr/bin/env python3
"""
Re-measures Endee's memory for each collection size, one collection at a time, the same way as the report's
Endee rows ("after reboot + restart + object fetch, no search"), and adds the main process's peak RES (VmHWM),
which the earlier measurements did not record.

For each size (default 1M 2M 3M 4M 8M 10M):
  1. restore   copy endee_backups/backup_<size>_int16.tar from S3 to the Radxa, recreate the Endee container so it
               registers the tar, restore it as <size>_index with Endee's restore API, check the vector count,
               then delete the backup and the tar (skipped if <size>_index already exists with every vector)
  2. reboot    docker compose down, sudo reboot, wait, stop Vespa / Qdrant / Redis / Milvus if they started at
               boot (nface containers are left alone), docker compose up -d, wait for Endee
  3. measure   check the vector cache cap, fetch one object (Endee loads the collection from disk, no search),
               read Endee's /memory report, the process's RES / private / shared / swap / peak, and free's
               used / buff/cache / available / swap
  4. delete    delete <size>_index (unless --keep), so the next size has the disk space
After the last size: one more reboot, so the board is left clean (Endee running, nothing loaded).

Results: one row per size in endee_remeasure_results.csv (next to this script), log in ~/benchmark_logs.

Disk (from the server code): Endee extracts the tar into $NDD_DATA_DIR/backups/.tmp and renames it into the data
folder, both on the eMMC, and refuses to start a restore unless that disk has tar size + 10 GiB free. The tar goes
to backups/radxa_benchmark, which can be bind-mounted to the SD card. The script checks this before copying; if it
is short it pauses and asks you to bind-mount the SD card folder (sudo on the Radxa), then checks again.
A deleted collection is only moved to $NDD_DATA_DIR/deleted; the script empties that folder after each delete.

  export ENDEE_TOKEN=...                                    (read -s, as before)
  python endee_remeasure.py --check                         check everything, change nothing
  python endee_remeasure.py                                 1M 2M 3M 4M 8M 10M at the 25% vector cache cap
  python endee_remeasure.py --sizes 10M --keep              10M only, keep the collection afterwards
  python endee_remeasure.py --sizes 10M --keep --keep-tar   ... and keep the backup tar (e.g. on the SD card)
  python endee_remeasure.py --sizes 10M --cap 50            after switching Endee to the 50% cap: uses the kept
                                                            10M_index (no restore), measures, deletes it
"""
import argparse
import csv
import os
import re
import subprocess
import sys
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run_benchmark_with_ram_and_temp_with_sudo_reboot as eb  # noqa: E402

# ============================================================
# SETTINGS
# ============================================================
S3_BASE = "s3://arn:aws:s3:us-east-1:787372716734:accesspoint/mithun/"
AWS_REGION = "us-east-1"
S3_KEY = "endee_backups/backup_{size}_int16.tar"
BACKUP_NAME = "backup_{size}_int16"
COLLECTION = "{size}_index"
SIZES = ["1M", "2M", "3M", "4M", "8M", "10M"]

ENDEE_DIR = "~/endee"
ENDEE_DATA = "/home/radxa/data"
ENDEE_BACKUP_DIR = ENDEE_DATA + "/backups/radxa_benchmark"      # /data/backups/radxa_benchmark in the container
ENDEE_DELETED_DIR = ENDEE_DATA + "/deleted"
ENDEE_CONTAINER = "endee"
SD_MOUNT = "/mnt/sdstore"
SD_BACKUP_DIR = SD_MOUNT + "/endee-backups"
MILVUS_DIR = "/home/radxa/milvus"
OTHER_CONTAINERS = ("vespa", "qdrant", "redis")
RESTORE_PRECHECK_GIB = 10.0      # Endee's restore precheck: free space >= tar size + 10 GiB (MINIMUM_REQUIRED_FS_BYTES)
DISK_MARGIN_GIB = 1.0
CACHE_GIB = {25: 1.508, 50: 3.016}   # vector cache Endee sets at each cap on this board
SETTLE_AFTER_FETCH = 10          # seconds between the object fetch and the reading

OUTPUT_CSV = os.path.join(HERE, "endee_remeasure_results.csv")
LOG_DIR = "~/benchmark_logs"
GIB = 1024 ** 3
_LOG = None


class StepFailed(Exception):
    pass


# ============================================================
# HELPERS
# ============================================================
def log(msg=""):
    line = f"[{datetime.now():%H:%M:%S}] {msg}"
    print(line, flush=True)
    if _LOG:
        _LOG.write(line + "\n")
        _LOG.flush()


def fail(msg):
    raise StepFailed(msg)


def server(script, timeout=120):
    try:
        return eb.run_on_server(script + "\n", timeout=timeout)
    except Exception as e:  # noqa: BLE001
        fail(f"server command failed: {e}")


def server_quiet(script, timeout=120):
    try:
        return eb.run_on_server(script + "\n", timeout=timeout)
    except Exception as e:  # noqa: BLE001
        return f"(failed: {str(e).splitlines()[0]})"


def guarded(fn, *args, **kwargs):
    """The benchmark script's helpers call fatal() (sys.exit) on failure; turn that into StepFailed."""
    try:
        return fn(*args, **kwargs)
    except SystemExit as e:
        fail(f"{getattr(fn, '__name__', fn)} gave up ({e})")


def gib(n):
    return None if n is None else round(n / GIB, 3)


def millions(size):
    return int(size.rstrip("M"))


def endee_api(method, path, body=None, timeout=120):
    import requests
    from endee import endee
    nd = endee.Endee(token=eb.TOKEN)
    nd.set_base_url(eb.BASE_URL)
    return requests.request(method, f"{nd.base_url}{path}", headers={"Authorization": nd.token},
                            json=body, timeout=timeout)


def collection_count(name):
    """total_elements, or None if the collection does not exist."""
    r = endee_api("GET", f"/collection/{name}")
    if r.status_code == 404:
        return None
    r.raise_for_status()
    return r.json().get("total_elements")


def list_collections():
    from endee import endee
    nd = endee.Endee(token=eb.TOKEN)
    nd.set_base_url(eb.BASE_URL)
    return [c["name"] for c in nd.list_collections()]


def cache_cap():
    """(cap percent, ceiling MB, where it was read). Endee logs at every start (log code 2106):
    'Vector cache ceiling: <N> MB (<pct>% of available memory at startup)'. The last such line is the
    running server's. Falls back to the container's env (NDD_VECTOR_CACHE_MAX_MEM_PERCENT, default 25)."""
    out = server_quiet(f"cd {ENDEE_DIR} && docker compose logs endee 2>&1 | grep 'Vector cache ceiling' | tail -1")
    m = re.search(r"Vector cache ceiling:\s*([\d,.]+)\s*MB\s*\((\d+)%", out)
    if m:
        return int(m.group(2)), float(m.group(1).replace(",", "")), "startup log"
    out = server_quiet(f"cd {ENDEE_DIR} && CID=$(docker compose ps -q endee) && [ -n \"$CID\" ] && "
                       f"docker inspect -f '{{{{range .Config.Env}}}}{{{{println .}}}}{{{{end}}}}' $CID"
                       f" 2>/dev/null | grep '^NDD_VECTOR_CACHE_MAX_MEM_PERCENT=' || true")
    m = re.search(r"NDD_VECTOR_CACHE_MAX_MEM_PERCENT=(\d+)", out)
    return (int(m.group(1)) if m else 25), None, "container env" if m else "default (not set)"


def backup_listed(backup):
    r = endee_api("GET", "/backup")
    if r.status_code not in (200, 206):
        return False
    try:
        return backup in [k for k in r.json() if not k.startswith("_")]
    except Exception:  # noqa: BLE001
        return False


def compose_recreate():
    """down + up -d (not restart): a new container also sees a bind mount made after the old one started."""
    log("   docker compose down && up -d (Endee)")
    server(f"cd {ENDEE_DIR} && docker compose down 2>&1 && docker compose up -d 2>&1", timeout=600)
    guarded(eb.wait_for_endee)


def start_endee():
    server(f"cd {ENDEE_DIR} && docker compose up -d 2>&1", timeout=600)
    guarded(eb.wait_for_endee)


# ============================================================
# S3
# ============================================================
def s3_size(key):
    out = subprocess.run(["aws", "s3", "ls", S3_BASE + key, "--region", AWS_REGION],
                         text=True, capture_output=True, timeout=120)
    for line in out.stdout.splitlines():
        parts = line.split()
        if len(parts) >= 4 and parts[-1] == os.path.basename(key):
            return int(parts[2])
    return None


def s3_listing(prefix):
    out = subprocess.run(["aws", "s3", "ls", S3_BASE + prefix, "--region", AWS_REGION],
                         text=True, capture_output=True, timeout=120)
    return out.stdout.strip() or out.stderr.strip()


def stream_s3_to_server(key, remote_cmd, timeout=10800):
    log(f"   streaming s3 {key} -> Radxa")
    aws = subprocess.Popen(["aws", "s3", "cp", S3_BASE + key, "-", "--region", AWS_REGION],
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    ssh = subprocess.Popen(eb._ssh_cmd() + [remote_cmd], stdin=aws.stdout, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, text=True)
    aws.stdout.close()
    try:
        out, _ = ssh.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        ssh.kill()
        aws.kill()
        fail(f"copying {key} took longer than {timeout} s")
    aws.wait(timeout=60)
    err = aws.stderr.read().decode("utf-8", "replace").strip() if aws.stderr else ""
    if aws.returncode != 0 and err:
        log(f"   aws: {err.splitlines()[-1][:200]}")
    return aws.returncode, ssh.returncode, out or ""


# ============================================================
# DISK
# ============================================================
def disk_state():
    out = server_quiet(
        f"echo DATA_AVAIL $(df -B1 --output=avail {ENDEE_DATA} | tail -1)\n"
        f"mkdir -p {ENDEE_BACKUP_DIR} 2>/dev/null\n"
        f"echo BACKUP_AVAIL $(df -B1 --output=avail {ENDEE_BACKUP_DIR} | tail -1)\n"
        f"echo SAME_FS $([ \"$(stat -c %d {ENDEE_DATA})\" = \"$(stat -c %d {ENDEE_BACKUP_DIR})\" ] && echo yes || echo no)\n"
        f"echo SD_MOUNTED $(mountpoint -q {SD_MOUNT} && echo yes || echo no)\n"
        f"echo BACKUP_SRC $(findmnt -n -o SOURCE -T {ENDEE_BACKUP_DIR} 2>/dev/null)\n")
    st = {}
    for line in out.splitlines():
        parts = line.split(None, 1)
        if len(parts) == 2:
            st[parts[0]] = parts[1].strip()
    for k in ("DATA_AVAIL", "BACKUP_AVAIL"):
        try:
            st[k] = int(st.get(k, ""))
        except ValueError:
            st[k] = None
    return st


def space_problem(size, tar_bytes, tar_present=False):
    """None if the restore fits, else what is short. Endee extracts into $NDD_DATA_DIR/backups/.tmp (on the
    eMMC; only backups/radxa_benchmark is bind-mounted to the SD card) and renames into the data folder, and
    refuses to start unless that disk has tar size + 10 GiB free. The tar itself goes to the backup folder."""
    st = disk_state()
    if st["DATA_AVAIL"] is None or st["BACKUP_AVAIL"] is None:
        return f"could not read free disk space: {st}"
    tar = tar_bytes
    restore_need = tar + (RESTORE_PRECHECK_GIB + DISK_MARGIN_GIB) * GIB
    if st.get("SAME_FS") == "yes":
        need = restore_need + (0 if tar_present else tar)
        if st["DATA_AVAIL"] < need:
            return (f"the backup folder is on the eMMC (not bind-mounted to the SD card): eMMC free "
                    f"{gib(st['DATA_AVAIL'])} GiB, needed {gib(need)} GiB "
                    f"({'' if tar_present else 'tar ' + str(gib(tar)) + ' + '}restore: tar size + 10 GiB)")
        return None
    if not tar_present and st["BACKUP_AVAIL"] < tar + GIB:
        return f"the backup folder ({st.get('BACKUP_SRC')}) has {gib(st['BACKUP_AVAIL'])} GiB free; the tar needs {gib(tar)} GiB"
    if st["DATA_AVAIL"] < restore_need:
        return (f"eMMC free {gib(st['DATA_AVAIL'])} GiB; the restore needs tar size + 10 GiB = "
                f"{gib(restore_need)} GiB there (delete other collections or old tars on the eMMC)")
    return None


def ensure_space(size, tar_bytes, interactive, tar_present=False):
    while True:
        problem = space_problem(size, tar_bytes, tar_present)
        if not problem:
            return
        msg = (f"not enough disk for {size}: {problem}.\n"
               f"      On the Radxa (not this machine):\n"
               f"        mountpoint -q {SD_MOUNT} || sudo mount /dev/mmcblk0p1 {SD_MOUNT}\n"
               f"        sudo mkdir -p {SD_BACKUP_DIR} && sudo mount --bind {SD_BACKUP_DIR} {ENDEE_BACKUP_DIR}\n"
               f"      (or free disk space: other collections, old tars)")
        if not interactive:
            fail(msg)
        log("[WAIT] " + msg)
        input("      Press Enter when done (Ctrl+C to stop) ... ")


# ============================================================
# STEPS
# ============================================================
def restore(size, interactive, keep_tar=False):
    name, backup = COLLECTION.format(size=size), BACKUP_NAME.format(size=size)
    key = S3_KEY.format(size=size)
    expected = millions(size) * 1_000_000
    start_endee()
    n = collection_count(name)
    if n == expected:
        log(f"   {name} already exists with {n:,} vectors: no restore")
        return "existing collection"
    if n is not None:
        log(f"   {name} exists with {n:,} of {expected:,} vectors: deleting it and restoring again")
        delete_collection(name)
    tar_bytes = s3_size(key)
    if not tar_bytes:
        fail(f"s3 {key} not found. endee_backups/ has:\n{s3_listing('endee_backups/')}")
    dest = f"{ENDEE_BACKUP_DIR}/{backup}.tar"
    have = server(f"stat -c %s {dest} 2>/dev/null || echo 0").strip().splitlines()[-1]
    if have == str(tar_bytes):
        log(f"   {backup}.tar already on the Radxa with the right size: not copying again")
        ensure_space(size, tar_bytes, interactive, tar_present=True)
    else:
        ensure_space(size, tar_bytes, interactive)
        a, s, out = stream_s3_to_server(
            key, f"mkdir -p {ENDEE_BACKUP_DIR} && cat > {dest}.part && mv {dest}.part {dest} && stat -c %s {dest}")
        got = out.strip().splitlines()[-1] if out.strip() else "?"
        if a != 0 or s != 0 or got != str(tar_bytes):
            server_quiet(f"rm -f {dest}.part")
            fail(f"copying {key} failed (aws exit {a}, ssh exit {s}, {got} of {tar_bytes} bytes)")
        log(f"   {backup}.tar copied ({gib(tar_bytes)} GiB)")
    if not backup_listed(backup):
        # Endee registers a hand-copied tar only at startup (reconcileBackupsAtStartup)
        compose_recreate()
        t0 = time.time()
        while not backup_listed(backup):
            if time.time() - t0 > 180:
                fail(f"Endee does not list {backup} after a restart:\n" + server_quiet(
                    f"cd {ENDEE_DIR} && docker compose logs endee 2>&1 | grep -i -E 'reconcile|backup' | tail -5"))
            time.sleep(10)
    log(f"   Endee lists {backup}; restoring it as {name}")
    asked = time.time()
    resp = endee_api("POST", f"/backup/{backup}/restore", {"target_collection_name": name})
    log(f"   restore request: HTTP {resp.status_code} {resp.text[:200]}")
    if resp.status_code != 202:
        fail("Endee refused the restore (409 = name exists or another job is running; 404 = backup not registered)")
    # /status/restore always shows the db's last job: wait for ours (target <db>/<name>, started after the request)
    t0, phase = time.time(), None
    while True:
        time.sleep(15)
        try:
            st = endee_api("GET", "/status/restore").json()
        except Exception as e:  # noqa: BLE001
            log(f"   status not readable ({e}); trying again")
            continue
        ours = (str(st.get("target_collection_id", "")).endswith("/" + name)
                and (st.get("started_at") or 0) >= asked - 60)
        status = str(st.get("status", "")).lower()
        if ours and st.get("phase") != phase and status == "running":
            phase = st.get("phase")
            log(f"   restore {status}: phase {phase or '-'} ({time.time() - t0:.0f} s)")
        if ours and status in ("completed", "failed"):
            log(f"   restore {status} after {time.time() - t0:.0f} s {st.get('error_message') or ''}")
            if status == "failed":
                fail(f"Endee's restore failed: {st.get('error_message')}")
            break
        if time.time() - t0 > 7200:
            fail(f"restore not finished after 2 h: {st}")
    n = collection_count(name)
    if n != expected:
        fail(f"{name} has {n} vectors after the restore, expected {expected:,}")
    if keep_tar:
        # DELETE /backup would also delete the tar; with --keep-tar both the backup and the file stay
        log(f"   {name} restored: {n:,} vectors; {backup}.tar kept (--keep-tar) ({time.time() - t0:.0f} s)")
    else:
        d = endee_api("DELETE", f"/backup/{backup}")
        log(f"   DELETE /backup/{backup}: HTTP {d.status_code}")
        server_quiet(f"rm -f {dest}")
        log(f"   {name} restored: {n:,} vectors; backup and tar removed ({time.time() - t0:.0f} s)")
    return f"restored from s3 {key}"


def reboot():
    eb.POST_REBOOT_COMMANDS = [
        f"docker stop -t 300 {' '.join(OTHER_CONTAINERS)} >/dev/null 2>&1; "
        f"(cd {MILVUS_DIR} && docker compose down) >/dev/null 2>&1; true"]
    t0 = time.time()
    guarded(eb.restart_server)
    log(f"   rebooted and Endee started in {time.time() - t0:.0f} s")


def measure(size, want_cap):
    name = COLLECTION.format(size=size)
    cap, ceiling_mb, cap_src = cache_cap()
    if cap != want_cap:
        fail(f"Endee runs with a {cap}% vector cache cap ({cap_src}), expected {want_cap} (--cap)")
    log(f"   vector cache cap {cap}% ({cap_src}{', ceiling ' + str(ceiling_mb) + ' MB' if ceiling_mb else ''})")
    mem = endee_api("GET", f"/collection/{name}/memory").json()
    if mem["mem"]["graph_bytes"] > 0:
        fail(f"{name} is already in memory before the fetch (something searched it after the reboot)")
    log(f"   fetching one object from {name} (Endee loads it from disk, no search)")
    t0 = time.time()
    r = endee_api("POST", f"/collection/{name}/objects/query", {"ids": ["0"]}, timeout=1800)
    if r.status_code != 200:   # the body is msgpack: only the status code is used
        fail(f"object fetch failed: HTTP {r.status_code}")
    load_s = time.time() - t0
    time.sleep(SETTLE_AFTER_FETCH)
    mem = endee_api("GET", f"/collection/{name}/memory").json()
    ram = guarded(eb.measure_ram)
    others = server_quiet("docker ps --format '{{.Names}}' | grep -v -E '^(endee|nface)' | tr '\\n' ' '").strip()
    boot = server_quiet("cat /proc/sys/kernel/random/boot_id; cut -d' ' -f1 /proc/uptime").split()
    m, d = mem["mem"], mem["disk"]
    row = {
        "measured_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "size": size, "collection": name,
        "measured": "after reboot + restart + object fetch (no search)",
        "cache_cap_percent": cap, "cache_ceiling_mb": ceiling_mb,
        "vectors": collection_count(name),
        "load_from_disk_s": round(load_s, 1),
        "graph_gib": gib(m["graph_bytes"]), "vector_cache_gib": gib(m["vector_cache_bytes"]),
        "endee_reported_gib": gib(m["graph_bytes"] + m["vector_cache_bytes"]),
        "page_cache_gib": gib(m["mdbx_bytes"]), "disk_gib": gib(d["graph_bytes"] + d["mdbx_bytes"]),
        "process_res_gib": gib(ram.get("res")), "process_peak_res_gib": gib(ram.get("peak_res")),
        "process_private_gib": gib(ram.get("private")), "process_shared_gib": gib(ram.get("shared")),
        "process_swap_gib": gib(ram.get("swap")), "process_private_plus_swap_gib": gib(ram.get("private_plus_swap")),
        "docker_mem_gib": gib(ram.get("docker_mem")),
        "board_used_gib": gib(ram.get("sys_used")), "board_buff_cache_gib": gib(ram.get("sys_buff_cache")),
        "board_available_gib": gib(ram.get("sys_available")), "board_swap_used_gib": gib(ram.get("sys_swap_used")),
        "uptime_s": boot[1] if len(boot) > 1 else "", "boot_id": boot[0] if boot else "",
        "other_db_containers_running": others,
    }
    # The env variable only says what the container was given; the vector cache Endee actually built is the
    # proof of the cap (1.508 GiB at 25%, 3.016 GiB at 50% on this board). A mismatch stops the run unrecorded.
    exp = CACHE_GIB.get(cap)
    if exp and abs((row["vector_cache_gib"] or 0) - exp) > 0.01:
        fail(f"vector cache is {row['vector_cache_gib']} GiB, but the {cap}% cap gives {exp} GiB on this board: "
             f"Endee is not running with the cap you expect (row not recorded)")
    if others:
        log(f"   [WARN] other database containers were running: {others}")
    log(f"   {name}: RES {row['process_res_gib']} | peak {row['process_peak_res_gib']} | private "
        f"{row['process_private_gib']} | shared {row['process_shared_gib']} | swap {row['process_swap_gib']} | "
        f"reported {row['endee_reported_gib']} (graph {row['graph_gib']} + cache {row['vector_cache_gib']})")
    log(f"   board: used {row['board_used_gib']} | buff/cache {row['board_buff_cache_gib']} | available "
        f"{row['board_available_gib']} | swap {row['board_swap_used_gib']} | Endee page cache {row['page_cache_gib']}")
    return row


def delete_collection(name):
    r = endee_api("DELETE", f"/collection/{name}", timeout=600)
    log(f"   DELETE /collection/{name}: HTTP {r.status_code}")
    time.sleep(3)
    if collection_count(name) is not None:
        fail(f"{name} still exists after DELETE")
    # Endee only renames the folder to $NDD_DATA_DIR/deleted/<db>_<name>_xxxx and never frees it. The files
    # belong to the container's user, so empty the folder from inside the container, then from the host.
    server_quiet(f"cd {ENDEE_DIR} && docker compose exec -T endee sh -c 'rm -rf /data/deleted/* /data/deleted/.[!.]*' 2>&1; "
                 f"[ -d {ENDEE_DELETED_DIR} ] && rm -rf {ENDEE_DELETED_DIR}/* {ENDEE_DELETED_DIR}/.[!.]* 2>/dev/null; true",
                 timeout=900)
    left = server_quiet(f"du -sb {ENDEE_DELETED_DIR} 2>/dev/null | cut -f1").strip()
    try:
        left_gib = int(left) / GIB
    except ValueError:
        left_gib = 0
    if left_gib > 0.1:
        log(f"   [WARN] {ENDEE_DELETED_DIR} still holds {left_gib:.1f} GiB: empty it on the Radxa with "
            f"sudo rm -rf {ENDEE_DELETED_DIR}/*")
    else:
        log(f"   disk freed ({ENDEE_DELETED_DIR} emptied)")


def append_csv(row):
    new = not os.path.exists(OUTPUT_CSV)
    if not new:
        with open(OUTPUT_CSV, newline="") as f:
            if next(csv.reader(f), None) != list(row):
                fail(f"{OUTPUT_CSV} has other columns; move it away first")
    with open(OUTPUT_CSV, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)


# ============================================================
# CHECK
# ============================================================
def run_check(sizes, want_cap):
    ok = True

    def bad(msg):
        nonlocal ok
        ok = False
        log(f"   [FAIL] {msg}")

    log("Checking (nothing is changed)")
    if eb.TOKEN.startswith("<"):
        bad('ENDEE_TOKEN is not set: read -s ENDEE_TOKEN && export ENDEE_TOKEN')
    if eb.server_boot_id():
        log(f"   ssh {eb.SERVER_SSH}: ok")
    else:
        bad(f"cannot reach {eb.SERVER_SSH} over ssh")
        return False
    out = server_quiet(f"cd {ENDEE_DIR} && docker compose config --services >/dev/null 2>&1 && echo COMPOSE_OK\n"
                       "sudo -n -l reboot >/dev/null 2>&1 && echo SUDO_OK")
    if "COMPOSE_OK" in out:
        log("   compose file: ok")
    else:
        bad(f"no compose file in {ENDEE_DIR}")
    if "SUDO_OK" in out:
        log("   passwordless sudo reboot: ok")
    else:
        bad("sudo -n reboot is not allowed on the Radxa")
    if subprocess.run(["which", "aws"], capture_output=True).returncode != 0:
        bad("aws CLI not found on this machine")
    tars, missing = {}, False
    for size in sizes:
        key = S3_KEY.format(size=size)
        tars[size] = s3_size(key)
        if tars[size]:
            log(f"   s3 {key}: {gib(tars[size])} GiB")
        else:
            missing = True
            bad(f"s3 {key} not found")
    if missing:
        log("   endee_backups/ in S3:\n" + s3_listing("endee_backups/"))
    if eb.endee_http_up():
        try:
            names = list_collections()
            log(f"   Endee is up; collections: {', '.join(names) if names else 'none'}")
            for size in sizes:
                c = collection_count(COLLECTION.format(size=size))
                if c is not None:
                    log(f"   {COLLECTION.format(size=size)} exists ({c:,} vectors): it will be used if complete")
        except Exception as e:  # noqa: BLE001
            bad(f"Endee API: {e}")
        cap, ceiling_mb, cap_src = cache_cap()
        if cap == want_cap:
            log(f"   vector cache cap: {cap}% ({cap_src}{', ceiling ' + str(ceiling_mb) + ' MB' if ceiling_mb else ''})")
        else:
            bad(f"vector cache cap is {cap}% in the running container, --cap is {want_cap}")
    else:
        log("   Endee is not running now (the script starts it)")
    st = disk_state()
    log(f"   disk: eMMC free {gib(st['DATA_AVAIL'])} GiB | backup folder free {gib(st['BACKUP_AVAIL'])} GiB "
        f"({'same disk as the data' if st.get('SAME_FS') == 'yes' else 'separate: ' + str(st.get('BACKUP_SRC'))}) "
        f"| SD card mounted: {st.get('SD_MOUNTED')}")
    left = server_quiet(f"du -sh {ENDEE_DELETED_DIR} {ENDEE_DATA}/backups/.tmp 2>/dev/null; "
                        f"ls {ENDEE_BACKUP_DIR} 2>/dev/null | head -20").strip()
    if left:
        log("   leftovers that take eMMC space (deleted collections, restore temp folders, tars):\n      "
            + left.replace("\n", "\n      "))
    for size in sizes:
        p = space_problem(size, tars.get(size)) if tars.get(size) else "tar size unknown"
        log(f"   {size}: fits now" if not p else f"   {size}: will pause for the SD bind mount ({p})")
    log("CHECK OK" if ok else "CHECK FAILED")
    return ok


# ============================================================
# MAIN
# ============================================================
def main():
    global _LOG
    p = argparse.ArgumentParser(description="Re-measure Endee memory per collection (see the top of this file).")
    p.add_argument("--sizes", nargs="+", default=SIZES, help="default: %(default)s")
    p.add_argument("--cap", type=int, default=25, help="expected NDD_VECTOR_CACHE_MAX_MEM_PERCENT (default 25)")
    p.add_argument("--keep", action="store_true", help="do not delete the collections after measuring")
    p.add_argument("--keep-tar", action="store_true",
                   help="keep the backup and its tar after the restore (e.g. the 10M tar on the SD card)")
    p.add_argument("--no-final-reboot", action="store_true", help="skip the reboot after the last size")
    p.add_argument("--non-interactive", action="store_true", help="stop instead of pausing when disk is short")
    p.add_argument("--check", action="store_true", help="check everything, change nothing")
    args = p.parse_args()
    sizes = [s.upper() for s in args.sizes]
    for s in sizes:
        if not re.fullmatch(r"\d+M", s):
            sys.exit(f"bad size {s!r}")
    if args.check:
        sys.exit(0 if run_check(sizes, args.cap) else 1)
    if eb.TOKEN.startswith("<"):
        sys.exit('Set the token first: read -s ENDEE_TOKEN && export ENDEE_TOKEN')

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    path = os.path.expanduser(os.path.join(LOG_DIR, f"endee_remeasure_{stamp}.log"))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    _LOG = open(path, "a", encoding="utf-8")
    log(f"Endee re-measure: {' '.join(sizes)} at the {args.cap}% cap | log {path}")

    done, failed = [], []
    for i, size in enumerate(sizes, 1):
        name = COLLECTION.format(size=size)
        log(f"\n[{i}/{len(sizes)}] {size}")
        try:
            log(f"[{size}] 1/4 restore");  how = restore(size, not args.non_interactive, args.keep_tar)
            log(f"[{size}] 2/4 reboot");   reboot()
            log(f"[{size}] 3/4 measure");  row = measure(size, args.cap)
            row["data_source"] = how
            append_csv(row)
            done.append(size)
            if args.keep:
                log(f"[{size}] 4/4 keeping {name} (--keep)")
            else:
                log(f"[{size}] 4/4 delete");   delete_collection(name)
        except StepFailed as e:
            failed.append(size)
            log(f"[{size}] FAILED: {e}")
            log(f"   {name} is left as it is; rerun with --sizes {' '.join(sizes[i - 1:])} to continue")
            break
        except KeyboardInterrupt:
            log(f"[{size}] stopped by you; rerun with --sizes {' '.join(sizes[i - 1:])} to continue")
            failed.append(size)
            break
    if not args.no_final_reboot and not failed:
        log("\nFinal reboot (leaves the board clean)")
        try:
            reboot()
        except StepFailed as e:
            log(f"   final reboot failed: {e}")
    log(f"\nDone: {', '.join(done) or 'none'} | failed: {', '.join(failed) or 'none'} | results: {OUTPUT_CSV}")


if __name__ == "__main__":
    main()