#!/usr/bin/env python3
"""
Re-measures Vespa 3M paged after a reboot, this time waiting until Vespa publishes its own memory metric
(content.proton.documentdb.memory_usage.allocated_bytes), which the 2026-12-04 reading missed because it was
taken right after the restart.

  1. restore   stop Vespa, empty /home/radxa/vespa-data, extract the S3 backup into it (the same code that
               restored Vespa 1M for E3), start Vespa, wait until it holds all 3,000,000 documents
  2. reboot    docker stop vespa, sudo reboot, stop Endee / Qdrant / Redis / Milvus if they started at boot
               (nface containers are left alone), docker start vespa, wait until Vespa is up
  3. measure   A) as soon as Vespa holds all documents: content node and all Vespa processes (RES, private,
                  shared, swap, peak) and the board (free) - the same moment as the 12-04 reading
               B) poll the metrics proxy every 30 s until the documentdb metric appears (up to --metric-wait
                  minutes), then read everything again together with the metric. No search runs.
  4. clean     stop Vespa and empty /home/radxa/vespa-data (unless --keep), then a final reboot

Results: one row per reading (A and B) in vespa_remeasure_results.csv next to this script; log in
~/benchmark_logs.

  python vespa_remeasure.py --check                  check everything, change nothing
  python vespa_remeasure.py                          run it
  python vespa_remeasure.py --s3-key vespa_backups/<name>.tar   if the backup has another name
"""
import argparse
import csv
import os
import subprocess
import sys
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run_vespa_benchmark_with_ram_and_temp_with_sudo_reboot as vb  # noqa: E402

S3_BASE = "s3://arn:aws:s3:us-east-1:787372716734:accesspoint/mithun/"
AWS_REGION = "us-east-1"
S3_KEY = "vespa_backups/vespa_3M_bfloat16_paged.tar"
DOC_TYPE = "VectorDBBench768D3MBf16Paged"
EXPECTED_DOCS = 3_000_000
ENDEE_DIR = "~/endee"
MILVUS_DIR = "/home/radxa/milvus"
OTHER_CONTAINERS = ("qdrant", "redis")
MIN_FREE_GIB = 15.0
OUTPUT_CSV = os.path.join(HERE, "vespa_remeasure_results.csv")
LOG_DIR = "~/benchmark_logs"
GIB = 1024 ** 3
_LOG = None


class StepFailed(Exception):
    pass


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
        return vb.run_on_server(script + "\n", timeout=timeout)
    except Exception as e:  # noqa: BLE001
        fail(f"server command failed: {e}")


def server_quiet(script, timeout=120):
    try:
        return vb.run_on_server(script + "\n", timeout=timeout)
    except Exception as e:  # noqa: BLE001
        return f"(failed: {str(e).splitlines()[0]})"


def guarded(fn, *args, **kwargs):
    try:
        return fn(*args, **kwargs)
    except SystemExit as e:
        fail(f"{getattr(fn, '__name__', fn)} gave up ({e})")


def gib(n):
    return None if n is None else round(n / GIB, 3)


# ---------- S3 (same as run_equal_recall.py) ----------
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


def tar_listing(key, lines=300):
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
    return names


def strip_components(names, anchor):
    for n in names:
        parts = n.split("/")
        if anchor in [p for p in parts if p not in ("", ".")]:
            return parts.index(anchor) + 1
    return 0


def stream_s3_to_server(key, remote_cmd, timeout=10800):
    log(f"   streaming s3 {key} -> Radxa")
    aws = subprocess.Popen(["aws", "s3", "cp", S3_BASE + key, "-", "--region", AWS_REGION],
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    ssh = subprocess.Popen(vb._ssh_cmd() + [remote_cmd], stdin=aws.stdout, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, text=True)
    aws.stdout.close()
    try:
        out, _ = ssh.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        ssh.kill()
        aws.kill()
        fail(f"extracting {key} took longer than {timeout} s")
    aws.wait(timeout=60)
    return aws.returncode, ssh.returncode, out or ""


# ---------- Vespa ----------
def vespa_image():
    return server_quiet(f"docker inspect -f '{{{{.Config.Image}}}}' {vb.VESPA_CONTAINER} 2>/dev/null").strip()


def data_dir_gib():
    out = server_quiet(f"du -sb {vb.VESPA_DATA_DIR} 2>/dev/null | cut -f1").strip()
    try:
        return int(out) / GIB
    except ValueError:
        return None


def emmc_free_gib():
    out = server_quiet(f"df -B1 --output=avail {vb.VESPA_DATA_DIR} 2>/dev/null | tail -1").strip()
    try:
        return int(out) / GIB
    except ValueError:
        return None


def wipe_data(image):
    d = vb.VESPA_DATA_DIR.rstrip("/")
    if not d.startswith("/home/radxa/") or d.count("/") < 3:
        fail(f"refusing to wipe {d!r}")
    out = server(f"mkdir -p {d}; docker run --rm -u 0:0 --entrypoint sh -v {d}:/w {image} "
                 "-c 'rm -rf /w/* /w/.[!.]* /w/..?* 2>/dev/null; ls -A /w | wc -l'", timeout=1800)
    if (out.strip().splitlines() or ["?"])[-1] != "0":
        fail(f"{d} is not empty after wiping")
    log(f"   {d} emptied")


def doc_count():
    n, note = vb.vespa_document_count()
    return n, note


def wait_for_docs(timeout=5400):
    t0 = time.time()
    while True:
        n, note = doc_count()
        if n == EXPECTED_DOCS:
            log(f"   Vespa holds {n:,} documents ({time.time() - t0:.0f} s)")
            return time.time() - t0
        if time.time() - t0 > timeout:
            fail(f"Vespa holds {n} documents after {timeout} s ({note}), expected {EXPECTED_DOCS:,}")
        time.sleep(30)


def metric_gib():
    try:
        v = vb.collection_ram_from_metrics(vb.fetch_metrics())
    except Exception:  # noqa: BLE001
        return None
    return gib(v)


# ---------- steps ----------
STOP_OTHERS = (f"(cd {ENDEE_DIR} && docker compose down) >/dev/null 2>&1; "
               f"(cd {MILVUS_DIR} && docker compose down) >/dev/null 2>&1; "
               f"docker stop -t 300 {' '.join(OTHER_CONTAINERS)} >/dev/null 2>&1; true")


def start_vespa():
    """Endee also listens on port 8080, so every other database is stopped before Vespa starts."""
    server(STOP_OTHERS, timeout=900)
    server(f"docker start {vb.VESPA_CONTAINER} 2>&1", timeout=300)
    guarded(vb.wait_for_vespa)


def restore(key, image, assume_yes, reuse=False):
    if reuse:
        have = data_dir_gib() or 0
        if have < 5:
            fail(f"--reuse-extracted: {vb.VESPA_DATA_DIR} holds only {have:.1f} GiB, not an extracted 3M backup")
        log(f"   reusing the extracted backup in {vb.VESPA_DATA_DIR} ({have:.1f} GiB): no download")
        start_vespa()
        wait_for_docs()
        log("   flushing to disk before the reboot (triggerFlush), so the restart does not replay the log")
        log("   " + server_quiet(f"docker exec {vb.VESPA_CONTAINER} /opt/vespa/bin/vespa-proton-cmd --local triggerFlush 2>&1 | tail -2").strip())
        return
    size = s3_size(key)
    if not size:
        fail(f"s3 {key} not found. vespa_backups/ has:\n{s3_listing('vespa_backups/')}")
    have = data_dir_gib() or 0
    if have > 0.01 and not assume_yes:
        log(f"[ASK] {vb.VESPA_DATA_DIR} holds {have:.1f} GiB now; it will be emptied before the restore.")
        if input("      Type yes to empty it and continue: ").strip().lower() != "yes":
            fail("stopped: the Vespa data folder was not emptied")
    free = (emmc_free_gib() or 0) + have
    if free < max(MIN_FREE_GIB, size / GIB * 1.2):
        fail(f"not enough eMMC space: ~{free:.1f} GiB after emptying Vespa's folder, the backup is {gib(size)} GiB")
    server(f"docker stop -t 600 {vb.VESPA_CONTAINER} 2>&1 || true", timeout=900)
    wipe_data(image)
    names = tar_listing(key)
    if not names:
        fail(f"could not list s3 {key}")
    strip = strip_components(names, os.path.basename(vb.VESPA_DATA_DIR))
    log(f"   {key} ({gib(size)} GiB): first entry {names[0]!r}, --strip-components={strip}")
    a, s, out = stream_s3_to_server(
        key, f"docker run --rm -i -u 0:0 --entrypoint sh -v {vb.VESPA_DATA_DIR}:/t {image} -c "
             f"'tar -xf - -C /t --strip-components={strip} --numeric-owner --same-owner && echo EXTRACT_OK'")
    if a != 0 or s != 0 or "EXTRACT_OK" not in out:
        fail(f"restoring {key} failed (aws exit {a}, ssh exit {s}): {out.strip()[-300:]}")
    log(f"   extracted: {data_dir_gib():.1f} GiB in {vb.VESPA_DATA_DIR}")
    start_vespa()
    wait_for_docs()
    log("   flushing to disk before the reboot (triggerFlush), so the restart does not replay the log")
    log("   " + server_quiet(f"docker exec {vb.VESPA_CONTAINER} /opt/vespa/bin/vespa-proton-cmd --local triggerFlush 2>&1 | tail -2").strip())


def reboot():
    vb.POST_REBOOT_COMMANDS = [STOP_OTHERS]
    t0 = time.time()
    guarded(vb.restart_server)
    log(f"   rebooted and Vespa started in {time.time() - t0:.0f} s")
    return time.time()


def plain_reboot():
    """Final reboot with Vespa's data folder empty: reboot and wait, without starting Vespa."""
    old = vb.server_boot_id()
    try:
        subprocess.run(vb._ssh_cmd() + ["sudo -n reboot"], text=True, capture_output=True, timeout=60)
    except subprocess.TimeoutExpired:
        pass
    t0 = time.time()
    time.sleep(20)
    while True:
        b = vb.server_boot_id()
        if b and b != old:
            break
        if time.time() - t0 > 900:
            fail("the Radxa did not come back within 900 s after the final reboot")
        time.sleep(10)
    time.sleep(60)
    server_quiet(f"docker stop -t 120 {vb.VESPA_CONTAINER} 2>&1; true", timeout=300)
    log(f"   back after {time.time() - t0:.0f} s; Vespa left stopped (its data folder is empty)")


def reading(label, started_at, metric=None):
    ram = guarded(vb.measure_ram)
    node, tot = ram.get("node") or {}, ram.get("total") or {}
    others = server_quiet("docker ps --format '{{.Names}}' | grep -v -E '^(vespa|nface)' | tr '\\n' ' '").strip()
    boot = server_quiet("cut -d' ' -f1 /proc/uptime").strip()
    row = {
        "measured_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "reading": label, "doc_type": DOC_TYPE, "documents": doc_count()[0],
        "seconds_after_vespa_start": round(time.time() - started_at),
        "uptime_s": boot,
        "vespa_reported_gib": metric,
        "node_res_gib": gib(node.get("res")), "node_peak_res_gib": gib(node.get("peak_res")),
        "node_private_gib": gib(node.get("private")), "node_shared_gib": gib(node.get("shared")),
        "node_swap_gib": gib(node.get("swap")), "node_private_plus_swap_gib": gib(node.get("private_plus_swap")),
        "vespa_total_res_gib": gib(tot.get("res")), "vespa_total_private_gib": gib(tot.get("private")),
        "vespa_total_shared_gib": gib(tot.get("shared")), "vespa_total_swap_gib": gib(tot.get("swap")),
        "vespa_total_private_plus_swap_gib": gib(tot.get("private_plus_swap")),
        "docker_mem_gib": gib(ram.get("docker_mem")),
        "board_used_gib": gib(ram.get("sys_used")), "board_buff_cache_gib": gib(ram.get("sys_buff_cache")),
        "board_available_gib": gib(ram.get("sys_available")), "board_swap_used_gib": gib(ram.get("sys_swap_used")),
        "other_db_containers_running": others,
    }
    log(f"   [{label}] node RES {row['node_res_gib']} | peak {row['node_peak_res_gib']} | private "
        f"{row['node_private_gib']} | shared {row['node_shared_gib']} | swap {row['node_swap_gib']} | "
        f"all Vespa RES {row['vespa_total_res_gib']}, cannot drop {row['vespa_total_private_plus_swap_gib']} | "
        f"reported by Vespa {metric}")
    log(f"   [{label}] board used {row['board_used_gib']} | buff/cache {row['board_buff_cache_gib']} | "
        f"available {row['board_available_gib']} | swap {row['board_swap_used_gib']}")
    if others:
        log(f"   [WARN] other database containers were running: {others}")
    return row


def measure(metric_wait_min):
    started = time.time()
    wait_for_docs()
    rows = [reading("A: Vespa holds all documents", started, metric_gib())]
    log(f"   waiting for Vespa's documentdb memory metric (every 30 s, up to {metric_wait_min} min)")
    t0, m = time.time(), None
    while time.time() - t0 < metric_wait_min * 60:
        m = metric_gib()
        if m is not None:
            break
        time.sleep(30)
    if m is None:
        log(f"   [WARN] the metric did not appear within {metric_wait_min} min; what the metrics proxy has:")
        log_metric_names()
    else:
        log(f"   metric appeared after {time.time() - t0:.0f} s: {m} GiB")
    rows.append(reading("B: metric available" if m is not None else "B: metric not available", started, m))
    # The same reading with your measure_vespa_ram.py, so the value comes from exactly the code that measured
    # Vespa 1M and 3M default (its row goes into vespa_collection_ram_results.csv, labelled "as found").
    script = os.path.join(HERE, "measure_vespa_ram.py")
    if os.path.exists(script):
        log("   running measure_vespa_ram.py for the same moment")
        out = subprocess.run([sys.executable, script, DOC_TYPE], text=True, capture_output=True, timeout=900)
        for line in (out.stdout + out.stderr).strip().splitlines()[-14:]:
            log("      " + line)
    else:
        log("   [NOTE] measure_vespa_ram.py not found next to this script: skipped")
    return rows


def log_metric_names():
    """Which documentdb memory metrics and document types the metrics proxy reports right now."""
    try:
        metrics = vb.fetch_metrics()
    except Exception as e:  # noqa: BLE001
        log(f"      could not read the metrics proxy: {e}")
        return
    seen = set()
    for dims, values in vb._metric_entries(metrics):
        for k in values:
            if "documentdb.memory_usage" in k:
                seen.add((k, tuple(sorted((str(a), str(b)) for a, b in dims.items()))))
    if not seen:
        log("      no documentdb.memory_usage metric at all")
    for k, dims in sorted(seen)[:15]:
        log(f"      {k}  {dict(dims)}")


def append_csv(rows):
    new = not os.path.exists(OUTPUT_CSV)
    with open(OUTPUT_CSV, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        if new:
            w.writeheader()
        w.writerows(rows)


def clean(image):
    server(f"docker stop -t 600 {vb.VESPA_CONTAINER} 2>&1 || true", timeout=900)
    wipe_data(image)


def run_check(key):
    ok = True
    log("Checking (nothing is changed)")
    if not vb.server_boot_id():
        log(f"   [FAIL] cannot reach {vb.SERVER_SSH} over ssh")
        return False
    log(f"   ssh {vb.SERVER_SSH}: ok")
    if "SUDO_OK" in server_quiet("sudo -n -l reboot >/dev/null 2>&1 && echo SUDO_OK"):
        log("   passwordless sudo reboot: ok")
    else:
        ok = False
        log("   [FAIL] sudo -n reboot is not allowed on the Radxa")
    image = vespa_image()
    if image:
        log(f"   container {vb.VESPA_CONTAINER}: image {image}")
    else:
        ok = False
        log(f"   [FAIL] no container named {vb.VESPA_CONTAINER}")
    size = s3_size(key)
    if size:
        log(f"   s3 {key}: {gib(size)} GiB")
        names = tar_listing(key, 40)
        log("   first entries in the tar (should be the whole vespa-data folder, incl. the deployed application):\n      "
            + "\n      ".join(names[:12]))
    else:
        ok = False
        log(f"   [FAIL] s3 {key} not found. vespa_backups/ has:\n{s3_listing('vespa_backups/')}")
    have = data_dir_gib()
    log(f"   {vb.VESPA_DATA_DIR} holds {have if have is None else round(have, 1)} GiB now (it will be emptied; the run asks first)")
    free = emmc_free_gib()
    log(f"   eMMC free {None if free is None else round(free, 1)} GiB")
    log("CHECK OK" if ok else "CHECK FAILED")
    return ok


def main():
    global _LOG
    p = argparse.ArgumentParser(description="Re-measure Vespa 3M paged (see the top of this file).")
    p.add_argument("--s3-key", default=S3_KEY)
    p.add_argument("--metric-wait", type=int, default=20, help="minutes to wait for the metric (default 20)")
    p.add_argument("--keep", action="store_true", help="leave the restored data and Vespa running")
    p.add_argument("--yes", action="store_true", help="empty the Vespa data folder without asking")
    p.add_argument("--reuse-extracted", action="store_true",
                   help="the backup is already extracted in the Vespa data folder: skip the download")
    p.add_argument("--no-final-reboot", action="store_true")
    p.add_argument("--check", action="store_true")
    args = p.parse_args()
    vb.DOC_TYPE = DOC_TYPE
    if args.check:
        sys.exit(0 if run_check(args.s3_key) else 1)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    path = os.path.expanduser(os.path.join(LOG_DIR, f"vespa_remeasure_{stamp}.log"))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    _LOG = open(path, "a", encoding="utf-8")
    log(f"Vespa 3M paged re-measure | log {path}")
    image = vespa_image()
    try:
        if not image:
            fail(f"no container named {vb.VESPA_CONTAINER}")
        log("[1/4] restore");  restore(args.s3_key, image, args.yes, args.reuse_extracted)
        log("[2/4] reboot");   reboot()
        log("[3/4] measure");  rows = measure(args.metric_wait)
        append_csv(rows)
        if args.keep:
            log("[4/4] keeping the data (--keep)")
        else:
            log("[4/4] clean");  clean(image)
            if not args.no_final_reboot:
                log("   final reboot");  plain_reboot()
        log(f"Done | results: {OUTPUT_CSV}")
    except StepFailed as e:
        log(f"FAILED: {e}")
    except KeyboardInterrupt:
        log("stopped by you")


if __name__ == "__main__":
    main()