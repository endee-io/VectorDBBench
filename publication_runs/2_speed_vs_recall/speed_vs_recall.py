#!/usr/bin/env python3
"""speed-vs-recall (: speed-vs-recall curves, 1M and 10M, dense search (k = 30, 16 clients).
For every DB setup: ef (search depth) in EF_GRID (default 30, 50, 80, 128, 200, 320, 512, 1024), and for every ef
  - ROUND 1: the collection is loaded / restored, the DB is started (page cache dropped), one unrecorded warm-up pass, then every ef
    is run REPS[0] times (default 3), repetitions in rounds over the whole grid (all ef, then all ef again, ...);
  - ROUND 2 (the "reload"): the collection is loaded / restored AGAIN from scratch and the same grid is run REPS[1] times (default 3).
10M: both rounds RESTORE the recorded collection from its S3 backup (no rebuild). 1M: both rounds LOAD the collection fresh with the
recorded 1M load command. Milvus runs with both vector types (BFLOAT16 as recorded, and FLOAT16; at 10M from the FLOAT16 S3 backup,
at 1M loaded fresh with --vector-dtype float16). Every run is stored on its own; NOTHING is averaged. The best run per ef (highest QPS) is
only marked in the summary. Only the search depth changes; recall@30 and nDCG from the serial pass (all 1,000 queries), QPS and p99 from
the 16-client pass (30 s), serial p99 / p95 from the serial pass. Same settings as the recorded runs: Vespa query timeout 30 s, Redis search
timeout 30 s with 'fail on timeout' (compose changed for the Redis rounds only, restored after).
RESUME: every run is a file (<out>/<scale>/<dbtag>/round<N>/ef<ef>_run<R>.json); a rerun with the same out folder skips finished runs, and a
round with all runs done is not restored / loaded again. A failed or interrupted run is simply measured again.
usage: speed_vs_recall.py <out folder> <10m|1m> [dbtag ...]   (DRY_RUN=1: plan only)   env: SWEEP_EF_GRID="30,50,..." SWEEP_REPS="3,3" """
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.normpath(_os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "../engine")))
import cfg  # noqa: E402  (settings from config.sh)
import csv, json, os, re, shlex, subprocess, sys, time
from pathlib import Path

OUT = Path(sys.argv[1]).resolve(); SCALE = sys.argv[2]; ONLY = sys.argv[3:]; DRY = os.environ.get("DRY_RUN") == "1"
assert SCALE in ("10m", "1m")
OUT.mkdir(parents=True, exist_ok=True)
RAMDIR = Path(f"{cfg.ENGINE_DIR}/ram_disk"); sys.path.insert(0, str(RAMDIR)); os.chdir(RAMDIR)
import ram_disk as rm  # noqa: E402

EF_GRID = [int(x) for x in os.environ.get("SWEEP_EF_GRID", "30,50,80,128,200,320,512,1024").split(",")]
REPS = [int(x) for x in os.environ.get("SWEEP_REPS", "3,3").split(",")]
K = 30
B1M = Path(f"{cfg.ENGINE_DIR}")
PUB = Path(cfg.RUNS_DIR) / (cfg.FILTER_10M_RUN if SCALE == "10m" else cfg.FILTER_1M_RUN)
DATASET = "Large Cohere (768dim, 10M)" if SCALE == "10m" else "Medium Cohere (768dim, 1M)"
CASE = "Performance768D10M" if SCALE == "10m" else "Performance768D1M"
EF_FLAG = {"endee": "--ef-search", "milvus": "--ef-search", "qdrant": "--hnsw-ef", "vespa": "--ef-search", "redis": "--ef-runtime"}
DBS = [("endee", "endee"), ("milvus", "milvus"), ("milvus_fp16", "milvus"), ("qdrant", "qdrant"), ("redis", "redis"), ("vespa", "vespa")]
FP16_KEY = "milvus/m10m_filter_hnsw_vecfield_fp16_etcd_minio_20261128.tar"      # under dense_10m_filter/ in the S3 backup folder
FP16_COLL = {"10m": "m10m_filter_hnsw_vecfield_fp16", "1m": "m1m_filter_hnsw_vecfield_fp16"}
DROP = {"--dataset-with-size-type": 1, "--case-type": 1, "--k": 1, "--num-concurrency": 1, "--concurrency-duration": 1,
        "--concurrency-timeout": 1, "--task-label": 1, "--db-label": 1, "--label-percentage": 1, "--filter-rate": 1,
        "--skip-drop-old": 0, "--drop-old": 0, "--skip-load": 0, "--load": 0, "--search-serial": 0, "--search-concurrent": 0,
        "--skip-search-serial": 0, "--skip-search-concurrent": 0}
EXTRA_ENV = {"vespa": {"VESPA_QUERY_TIMEOUT": "30s", **({"VESPA_DISK_LIMIT": "0.9"} if SCALE == "10m" else {})}}
COMPOSE = "~/db-builds/redis/docker-compose.yml"
REDIS_SED = (f"sed -i 's|command: \\[\"redis-server\", \"--requirepass\", \"{cfg.REDIS_PASSWORD}\"\\]|command: [\"redis-server\", \"--requirepass\", "
             f"\"{cfg.REDIS_PASSWORD}\", \"--search-timeout\", \"30000\", \"--search-on-timeout\", \"fail\", \"--save\", \"\"]|'")
RUN_TIMEOUT = 1800
ORIG_KEYS = dict(rm.S3_KEYS)          # the recorded S3 keys; Milvus FLOAT16 temporarily uses its own key (set per round, never left behind)

if SCALE == "10m":
    rm.SCALE, rm.CASE_TYPE, rm.N_DOCS, rm.READY_MULT = "10m", "Performance768D10M", 10_000_000, 4
    rm.VESPA_PROJECT, rm.ENDEE_DATA = "vespa_ram10m", f"{cfg.NDD_DIR}/data_ram10m"
    rm.CONF = {db: (c[0], c[1], c[2], [*rm.CONF[db][3], *(c[3] or [])]) for db, c in rm.CONF10.items()}
else:
    rm.SCALE, rm.CASE_TYPE, rm.N_DOCS, rm.READY_MULT = "1m", "Performance768D1M", 1_000_000, 1
    rm.VESPA_PROJECT, rm.ENDEE_DATA = "vespa_ram1m", f"{cfg.NDD_DIR}/data_ram1m"
_native = rm.native
def safe_native(db, coll):
    try: return _native(db, coll)
    except Exception as e: return {"error": repr(e)[:200]}
rm.native = safe_native


def block(db, name):
    txt = cfg.localize((PUB / f"commands_{db}.txt").read_text())
    return txt.split(f"# ---- {db} / filter / {name} ")[1].split("# ----")[0].split("\n", 1)[1].strip()


def recorded(db, dbtag):
    """sub-command + DB flags of the recorded label_50p command (run-control and filter flags removed)"""
    toks = [t for t in shlex.split(block(db, "label_50p_s1").replace("\\\n", " ")) if not re.match(r"^[A-Z_]+=", t)]
    i = toks.index("vectordbbench"); sub = toks[i + 1]; rest = toks[i + 2:]; flags = []; j = 0
    while j < len(rest):
        if rest[j] in DROP:
            j += 1 + DROP[rest[j]]; continue
        flags.append(rest[j]); j += 1
    if dbtag == "milvus_fp16":
        flags[flags.index("--collection-name") + 1] = FP16_COLL[SCALE]
        flags[flags.index("--vector-dtype") + 1] = "float16"
    return sub, flags


def load_command(db, dbtag):
    """1M: the recorded load command (p0_load) with the searches skipped"""
    b = block(db, "p0_load")
    assert "--load" in b and "--drop-old" in b
    b = b.replace("--search-serial", "--skip-search-serial").replace("--search-concurrent", "--skip-search-concurrent")
    b = re.sub(r"--task-label \S+", f"--task-label 1m_sweep_{dbtag}_load", b)
    if dbtag == "milvus_fp16":
        b = re.sub(r"--collection-name \S+", f"--collection-name {FP16_COLL[SCALE]}", b)
        b = b.replace("--vector-dtype bfloat16", "--vector-dtype float16")
    return b


def with_ef(flags, db, ef):
    out, i = [], 0
    while i < len(flags):
        if flags[i] == EF_FLAG[db]:
            i += 2; continue
        out.append(flags[i]); i += 1
    return out + [EF_FLAG[db], str(ef)]


def redis_settings(on):
    if on:
        rm.ssh(f"f={COMPOSE}; [ -f $f.bak_equal_recall ] || cp $f $f.bak_equal_recall; " + REDIS_SED + " $f", check=True)
        if "search-timeout" not in rm.ssh(f"grep command {COMPOSE}")[1]:
            raise RuntimeError("could not set the Redis search settings")
    else:
        rm.ssh(f"f={COMPOSE}; [ -f $f.bak_equal_recall ] && mv $f.bak_equal_recall $f; true")


def redis_check():
    out = rm.ssh(f"docker exec redis redis-cli -a {cfg.REDIS_PASSWORD} --no-auth-warning CONFIG GET search-timeout; "
                 f"docker exec redis redis-cli -a {cfg.REDIS_PASSWORD} --no-auth-warning CONFIG GET search-on-timeout")[1].replace("\n", " ")
    rm.log(f"  Redis settings in use: {out}")
    if "search-timeout 30000" not in out or "search-on-timeout fail" not in out:
        raise RuntimeError(f"Redis runs with the wrong settings: {out}")


def run_dir(dbtag, rnd):
    return OUT / SCALE / dbtag / f"round{rnd}"


def run_file(dbtag, rnd, ef, rep):
    return run_dir(dbtag, rnd) / f"ef{ef}_run{rep}.json"


def missing(dbtag, rnd):
    return [(rep, ef) for rep in range(1, REPS[rnd - 1] + 1) for ef in EF_GRID if not run_file(dbtag, rnd, ef, rep).exists()]


class DbDown(Exception):
    pass


def run_point(db, dbtag, sub, flags, env, rnd, ef, rep):
    """one VectorDBBench dense run (serial recall pass + 16-client pass) at this ef -> stored in its own file; one retry"""
    tl = f"{SCALE}_sweep_{dbtag}_r{rnd}_ef{ef}_run{rep}"
    args = [rm.VDBB, sub, *with_ef(flags, db, ef), "--dataset-with-size-type", DATASET, "--case-type", CASE, "--k", str(K),
            "--num-concurrency", "16", "--concurrency-duration", "30", "--concurrency-timeout", "3600",
            "--task-label", tl, "--db-label", f"{db}_sweep", "--skip-drop-old", "--skip-load", "--search-serial", "--search-concurrent"]
    d = run_dir(dbtag, rnd); d.mkdir(parents=True, exist_ok=True)
    for attempt in (1, 2):
        t0 = time.time(); outf = d / f"ef{ef}_run{rep}.out"
        with open(outf, "w") as of:
            p = subprocess.Popen(args, cwd=rm.REPO, env=env, stdout=of, stderr=subprocess.STDOUT, start_new_session=True)
            try:
                p.wait(timeout=RUN_TIMEOUT); timed_out = False
            except subprocess.TimeoutExpired:
                timed_out = True
                subprocess.run(["pkill", "-TERM", "-f", tl], capture_output=True); time.sleep(5)
                try: os.killpg(p.pid, 9)
                except Exception: pass
        text = outf.read_text(errors="replace")
        m = re.findall(r"write results to disk (\S+\.json)", text)
        errs = text.count("search_embedding error")
        res = None
        if not timed_out and m and os.path.exists(m[-1]):
            r = json.load(open(m[-1]))["results"][0]["metrics"]
            if r["recall"] > 0 and r["qps"] > 0 and errs <= 20:
                ms = lambda x: round(x * 1e3, 3)  # noqa: E731
                res = {"scale": SCALE, "dbtag": dbtag, "db": db, "round": rnd, "run": rep, "ef": ef, "k": K, "recall": r["recall"],
                       "ndcg": r["ndcg"], "qps": r["qps"], "serial_p99_ms": ms(r["serial_latency_p99"]), "serial_p95_ms": ms(r["serial_latency_p95"]),
                       "conc_p99_ms": ms(r["conc_latency_p99_list"][0]) if r.get("conc_latency_p99_list") else None,
                       "conc_p95_ms": ms(r["conc_latency_p95_list"][0]) if r.get("conc_latency_p95_list") else None,
                       "failed_calls": errs, "seconds": round(time.time() - t0), "time": time.strftime("%F %T"), "result_file": m[-1]}
        if res:
            tmp = run_file(dbtag, rnd, ef, rep).with_suffix(".tmp"); tmp.write_text(json.dumps(res, indent=1)); os.replace(tmp, run_file(dbtag, rnd, ef, rep))
            rm.log(f"  {dbtag} round {rnd} ef {ef:4d} run {rep}: recall {res['recall']:.4f}  QPS {res['qps']:8.1f}  p99 serial {res['serial_p99_ms']} ms  "
                   f"({res['seconds']}s, {errs} failed calls)")
            return True
        rm.log(f"  {dbtag} round {rnd} ef {ef} run {rep}: FAILED (attempt {attempt}; {'timeout' if timed_out else f'no valid result, {errs} failed calls'})")
        if attempt == 1:
            time.sleep(30)
    return False


def record_settings(dbtag, db, sub, coll, flags, mode, key):
    d = OUT / SCALE / dbtag; d.mkdir(parents=True, exist_ok=True)
    try:
        rm.RUN = d; rm.environment(db, coll)
    except Exception as e:
        rm.log(f"  environment record failed: {e!r}")
    def cmd(c):
        try: return subprocess.run(["bash", "-c", c], capture_output=True, text=True, timeout=60).stdout.strip()
        except Exception as e: return repr(e)
    rec = {"scale": SCALE, "dbtag": dbtag, "db": db, "vectordbbench_subcommand": sub, "collection": coll, "flags": flags, "case": CASE,
           "dataset": DATASET, "k": K, "concurrency": 16, "ef_grid": EF_GRID, "runs_per_round": REPS, "rounds": len(REPS),
           "how_loaded": (f"restored from {rm.S3B}/{key}" if mode == "restore" else f"loaded fresh with: {load_command(db, dbtag)}"),
           "extra_env": EXTRA_ENV.get(db, {}),
           "vectordbbench_git": cmd(f"cd {cfg.REPO_DIR} && git rev-parse --short HEAD && git status --short | wc -l"),
           "client_libs": cmd(f"{cfg.REPO_DIR}/venv/bin/pip list 2>/dev/null | grep -iE '^(pymilvus|qdrant-client|redis|pyvespa|endee) '"),
           "db_server_type": cmd(f"aws ec2 describe-instances --region us-east-1 --instance-ids {cfg.DB_INSTANCE_ID} --query "
                                 "'Reservations[0].Instances[0].InstanceType' --output text")}
    if db == "redis":
        rec["redis_live_settings"] = rm.ssh(f"docker exec redis redis-cli -a {cfg.REDIS_PASSWORD} --no-auth-warning CONFIG GET search-timeout; "
                                            f"docker exec redis redis-cli -a {cfg.REDIS_PASSWORD} --no-auth-warning CONFIG GET search-on-timeout; "
                                            f"docker exec redis redis-cli -a {cfg.REDIS_PASSWORD} --no-auth-warning CONFIG GET save")[1].split("\n")
    (d / "settings.json").write_text(json.dumps(rec, indent=1))


def warmup(db, sub, flags, env):
    args = [rm.VDBB, sub, *flags, "--dataset-with-size-type", DATASET, "--case-type", CASE, "--k", str(K), "--num-concurrency", "16",
            "--concurrency-duration", "30", "--concurrency-timeout", "3600", "--task-label", f"{SCALE}_sweep_{db}_warmup", "--db-label", f"{db}_sweep",
            "--skip-drop-old", "--skip-load", "--search-serial", "--search-concurrent"]
    t0 = time.time()
    try:
        with open(OUT / SCALE / "warmup.log", "a") as fh:
            r = subprocess.run(args, cwd=rm.REPO, env=env, stdout=fh, stderr=subprocess.STDOUT, timeout=3600, start_new_session=True)
        rm.log(f"  warm-up pass: rc {r.returncode} in {time.time() - t0:.0f}s")
    except Exception as e:
        rm.log(f"  warm-up pass did not finish ({e!r}) - continuing")


def answers():
    try: return rm.ssh("true", timeout=30)[0] == 0
    except Exception: return False


def one_round(dbtag, db, rnd):
    """returns True if the round is complete"""
    todo = missing(dbtag, rnd)
    if not todo:
        rm.log(f"===== {dbtag} round {rnd}: all runs done before - skipped"); return True
    sub, flags = recorded(db, dbtag)
    coll = flags[flags.index("--collection-name") + 1]
    mode = "restore" if SCALE == "10m" else "load"
    key = FP16_KEY if dbtag == "milvus_fp16" else ORIG_KEYS[db]
    env = {**os.environ, "NUM_PER_BATCH": "1000", "DATASET_LOCAL_DIR": f"{cfg.DATASET_DIR}", **EXTRA_ENV.get(db, {})}
    env.pop("RESULTS_LOCAL_DIR", None)
    rm.log(f"===== {SCALE} {dbtag} round {rnd}: {len(todo)} of {len(EF_GRID) * REPS[rnd - 1]} runs to do; {sub} collection {coll}; "
           f"{'restore from S3 ' + key if mode == 'restore' else 'load fresh'}")
    if DRY:
        rm.log(f"  DRY: PLAN {SCALE} {dbtag} round {rnd} runs {len(todo)} ef {EF_GRID} x {REPS[rnd - 1]}"); return True
    for _ in range(90):
        if answers(): break
        time.sleep(10)
    else:
        rm.log("  DB server not answering for 15 min - stopping (exit 4: the orchestrator restarts it and resumes)")
        summarize(); sys.exit(4)
    ok = False
    rm.RUN = OUT / SCALE / dbtag; (rm.RUN / db).mkdir(parents=True, exist_ok=True)      # where ram_disk.py writes its RAM readings
    try:
        rm.stop_everything(); rm.drop_caches()
        if db == "redis": redis_settings(True)
        rm.isolate(db); rm.wipe_test_data(db)
        cgs = rm.start_db(db); time.sleep(rm.SETTLE_S); rm.measure(db, None, "baseline", cgs)
        t0 = time.time()
        if mode == "restore":
            rm.S3_KEYS[db] = key
            rm.restore_10m(db); rm.log(f"  restored in {time.time() - t0:.0f}s")
            rm.drop_caches(); cgs = rm.start_db(db)
        else:
            d0 = OUT / SCALE / dbtag; d0.mkdir(parents=True, exist_ok=True)
            (d0 / f"load_round{rnd}.command.txt").write_text(load_command(db, dbtag) + "\n")
            with open(d0 / f"load_round{rnd}.log", "w") as fh:
                lr = subprocess.run(["bash", "-c", f"export PATH={cfg.REPO_DIR}/venv/bin:$PATH; cd {rm.REPO} && {load_command(db, dbtag)}"],
                                    env=env, stdout=fh, stderr=subprocess.STDOUT, timeout=2 * 3600, start_new_session=True)
            rm.log(f"  loaded in {time.time() - t0:.0f}s (rc {lr.returncode})")
            if lr.returncode != 0: raise RuntimeError(f"load failed (rc {lr.returncode})")
            rm.stop_db(db); rm.drop_caches(); cgs = rm.start_db(db)
        if db == "redis": redis_check()
        waited = rm.ready_full(db, coll); rm.log(f"  collection ready after {waited}s")
        time.sleep(rm.SETTLE_S); rm.measure(db, coll, f"after_start_round{rnd}", cgs, {"ready_after_s": waited})
        try: record_settings(dbtag, db, sub, coll, flags, mode, key)
        except Exception as e: rm.log(f"  settings record failed: {e!r} - continuing")
        warmup(db, sub, flags, env)
        fails = 0
        for rep, ef in todo:
            if run_file(dbtag, rnd, ef, rep).exists():
                continue
            if run_point(db, dbtag, sub, flags, env, rnd, ef, rep):
                fails = 0
            else:
                fails += 1
                if fails >= 3:
                    if not answers():
                        rm.log("  DB server stopped answering during the sweep - exit 4"); summarize(); sys.exit(4)
                    raise RuntimeError("3 runs in a row failed")
        try: rm.measure(db, coll, f"after_sweep_round{rnd}", cgs)
        except Exception as e: rm.log(f"  RAM after the sweep not measured: {e!r}")
        ok = not missing(dbtag, rnd)
    except Exception as e:
        rm.log(f"  FAILED: {e!r}")
    finally:
        try:
            rm.stop_db(db); rm.wipe_test_data(db); rm.restore(db)
        except Exception as e:
            rm.log(f"  cleanup: {e!r}")
        if db == "redis":
            try: redis_settings(False)
            except Exception as e: rm.log(f"  Redis compose restore: {e!r}")
    return ok


def all_runs():
    rows = []
    for dbtag, _ in DBS:
        for f in sorted((OUT / SCALE / dbtag).glob("round*/ef*_run*.json")):
            rows.append(json.load(open(f)))
    return rows


def summarize():
    (OUT / SCALE).mkdir(parents=True, exist_ok=True)
    rows = all_runs()
    best = {}
    for r in rows:
        k = (r["dbtag"], r["ef"])
        if k not in best or r["qps"] > best[k]["qps"]:
            best[k] = r
    lines = [f"# speed-vs-recall - speed vs recall, {SCALE} dense, k = 30, 16 clients", "",
             f"ef values {EF_GRID}; runs per ef: {REPS[0]} after the first load + {REPS[-1] if len(REPS) > 1 else 0} after the reload. Nothing is averaged. "
             "**Best run** per ef = the run with the highest QPS (its recall and latency are shown). All runs are in runs.csv.", ""]
    for dbtag, _ in DBS:
        pts = sorted({r["ef"] for r in rows if r["dbtag"] == dbtag})
        if not pts: continue
        lines += [f"## {dbtag}", "", "| ef | best run: recall | nDCG | QPS | serial p99 ms | which run | all runs: QPS (recall) |", "|---|---|---|---|---|---|---|"]
        for ef in pts:
            runs = sorted((r for r in rows if r["dbtag"] == dbtag and r["ef"] == ef), key=lambda r: (r["round"], r["run"]))
            b = best[(dbtag, ef)]
            lines.append(f"| {ef} | **{b['recall']:.4f}** | {b['ndcg']:.4f} | **{b['qps']:.1f}** | {b['serial_p99_ms']} | load {b['round']}, run {b['run']} | "
                         + " · ".join(f"{r['qps']:.0f} ({r['recall']:.4f})" for r in runs) + " |")
        lines.append("")
    (OUT / SCALE / "summary.md").write_text("\n".join(lines) + "\n")
    if rows:
        cols = ["scale", "dbtag", "db", "round", "run", "ef", "recall", "ndcg", "qps", "serial_p99_ms", "serial_p95_ms", "conc_p99_ms", "conc_p95_ms",
                "failed_calls", "seconds", "time", "best_for_ef", "result_file"]
        with open(OUT / SCALE / "runs.csv", "w", newline="") as fh:
            w = csv.DictWriter(fh, cols); w.writeheader()
            for r in sorted(rows, key=lambda r: (r["dbtag"], r["ef"], r["round"], r["run"])):
                w.writerow({**{c: r.get(c) for c in cols}, "best_for_ef": 1 if best[(r["dbtag"], r["ef"])] is r else 0})
    rm.RUN = None; rm.log(f"summary: {OUT / SCALE / 'summary.md'}, runs.csv ({len(rows)} runs)")


rm.RUN = None
rm.log(f"##### speed-vs-recall {SCALE}: {len([d for d, _ in DBS if not ONLY or d in ONLY])} DB setups x {len(REPS)} rounds x {len(EF_GRID)} ef x {REPS} runs -> {OUT}")
allok = True
for dbtag, db in DBS:
    if ONLY and dbtag not in ONLY: continue
    for rnd in range(1, len(REPS) + 1):
        allok = one_round(dbtag, db, rnd) and allok
summarize()
sys.exit(0 if allok else 1)
