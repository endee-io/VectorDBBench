#!/usr/bin/env python3
"""equal-recall at 1M (: 1M filters at EQUAL recall - the same test as the 10M run (equal_recall_10m.py), on the 1M filter collections.
For every DB and filter case: the smallest search depth (ef / hnsw_ef / ef_runtime) with recall@30 >= 0.95, then QPS and p99 there
(concurrency 2, 4, 8, 16, 24 + serial) - tune_ef.py test 2. Only the search depth changes; every DB keeps its default filter strategy.
Cases: label 50 %, 10 %, 5 % (LabelFilterPerformanceCase) and int 50 % (NewIntFilterPerformanceCase, filter rate 0.5).
Difference to 10M: there are no 1M backups, so each DB's 1M filter collection is LOADED FRESH with the recorded 1M filter load command
(searches skipped), then the DB is restarted with the page cache dropped (as the RAM runs), ready, one unrecorded warm-up pass.
Machine: c7i.2xlarge (the 1M machine). 5 DBs (Milvus BFLOAT16 as recorded at 1M). ef cap 2,048.
Settings: Vespa VESPA_QUERY_TIMEOUT=30s; Redis --search-timeout 30000 --search-on-timeout fail --save "" (compose changed for the Redis step
only, restored + verified after) - the same as the 10M run, so slow high-ef searches are not cut off silently.
Resumable: finished DB/case pairs are skipped; a DB with all 4 cases done is skipped (not loaded again).
usage: equal_recall_1m.py <out folder> [dbtag ...]   (DRY_RUN=1: plan only)"""
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.normpath(_os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "../engine")))
import cfg  # noqa: E402  (settings from config.sh)
import json, os, re, shlex, subprocess, sys, time
from pathlib import Path

OUT = Path(sys.argv[1]).resolve(); OUT.mkdir(parents=True, exist_ok=True); ONLY = sys.argv[2:]; DRY = os.environ.get("DRY_RUN") == "1"
RAMDIR = Path(f"{cfg.ENGINE_DIR}/ram_disk"); sys.path.insert(0, str(RAMDIR)); os.chdir(RAMDIR)
import ram_disk as rm  # noqa: E402

B1M = Path(f"{cfg.ENGINE_DIR}"); PUB = Path(cfg.RUNS_DIR) / cfg.FILTER_1M_RUN
PY = f"{cfg.PY}"; TUNE = str(B1M / "tune_ef.py")
DATASET = "Medium Cohere (768dim, 1M)"
CASES = [("label_50p", "LabelFilterPerformanceCase", ["--label-percentage", "0.5"]),
         ("label_10p", "LabelFilterPerformanceCase", ["--label-percentage", "0.1"]),
         ("label_5p", "LabelFilterPerformanceCase", ["--label-percentage", "0.05"]),
         ("int_50p", "NewIntFilterPerformanceCase", ["--filter-rate", "0.5"])]
# dbtag -> (db, load fresh?, collection override); the 4th field is unused at 1M (no FLOAT16 collection)
DBS = [("endee", "endee", True, None), ("milvus", "milvus", True, None), ("qdrant", "qdrant", True, None),
       ("redis", "redis", True, None), ("vespa", "vespa", True, None)]
DROP = {"--dataset-with-size-type": 1, "--case-type": 1, "--k": 1, "--num-concurrency": 1, "--concurrency-duration": 1,
        "--concurrency-timeout": 1, "--task-label": 1, "--db-label": 1, "--label-percentage": 1, "--filter-rate": 1,
        "--skip-drop-old": 0, "--drop-old": 0, "--skip-load": 0, "--load": 0, "--search-serial": 0, "--search-concurrent": 0,
        "--skip-search-serial": 0, "--skip-search-concurrent": 0}
EXTRA_ENV = {"vespa": {"VESPA_QUERY_TIMEOUT": "30s"}}
COMPOSE = "~/db-builds/redis/docker-compose.yml"
# exactly the change of the recorded Redis 10M filter rerun
REDIS_SED = (f"sed -i 's|command: \\[\"redis-server\", \"--requirepass\", \"{cfg.REDIS_PASSWORD}\"\\]|command: [\"redis-server\", \"--requirepass\", "
             f"\"{cfg.REDIS_PASSWORD}\", \"--search-timeout\", \"30000\", \"--search-on-timeout\", \"fail\", \"--save\", \"\"]|'")
REDIS_CMD_OLD = f'["redis-server", "--requirepass", "{cfg.REDIS_PASSWORD}"]'
REDIS_CMD_NEW = f'["redis-server", "--requirepass", "{cfg.REDIS_PASSWORD}", "--search-timeout", "30000", "--search-on-timeout", "fail", "--save", ""]'

rm.SCALE, rm.CASE_TYPE, rm.N_DOCS, rm.READY_MULT = "1m", "Performance768D1M", 1_000_000, 1
rm.VESPA_PROJECT, rm.ENDEE_DATA = "vespa_ram1m", f"{cfg.NDD_DIR}/data_ram1m"
_native = rm.native
def safe_native(db, coll):
    try: return _native(db, coll)
    except Exception as e: return {"error": repr(e)[:200]}
rm.native = safe_native


def recorded(db):
    """sub-command + DB flags of the recorded 1M label_50p command (run-control and filter flags removed)"""
    txt = cfg.localize((PUB / f"commands_{db}.txt").read_text())
    block = txt.split(f"# ---- {db} / filter / label_50p_s1 ")[1].split("# ----")[0]
    toks = shlex.split(block.split("\n", 1)[1].replace("\\\n", " "))
    toks = [t for t in toks if not re.match(r"^[A-Z_]+=", t)]
    i = toks.index("vectordbbench"); sub = toks[i + 1]; rest = toks[i + 2:]; flags = []; j = 0
    while j < len(rest):
        t = rest[j]
        if t in DROP:
            j += 1 + DROP[t]; continue
        flags.append(t); j += 1
    return sub, flags


def load_command(db):
    """the recorded 1M filter load command (p0_load) with the searches skipped; own task label"""
    txt = cfg.localize((PUB / f"commands_{db}.txt").read_text())
    block = txt.split(f"# ---- {db} / filter / p0_load ")[1].split("# ----")[0].split("\n", 1)[1].strip()
    assert "--load" in block and "--drop-old" in block, f"{db}: p0_load block has no --load/--drop-old"
    block = block.replace("--search-serial", "--skip-search-serial").replace("--search-concurrent", "--skip-search-concurrent")
    block = re.sub(r"--task-label \S+", f"--task-label 1m_equal_recall_{db}_load", block)
    return block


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


LOADS = {}


def record_settings(dbtag, db, sub, coll, flags, restore):
    """everything needed to reproduce this DB's numbers: environment (versions, machine), exact flags, settings, tool versions"""
    d = OUT / dbtag
    try:
        rm.RUN = d; rm.environment(db, coll)       # writes <dbtag>/<db>/environment.txt (image versions, Endee build, kernel, Milvus config)
    except Exception as e:
        rm.log(f"  environment record failed: {e!r}")
    def cmd(c):
        try: return subprocess.run(["bash", "-c", c], capture_output=True, text=True, timeout=60).stdout.strip()
        except Exception as e: return repr(e)
    rec = {"dbtag": dbtag, "db": db, "vectordbbench_subcommand": sub, "collection": coll, "flags": flags,
           "loaded_fresh_with": load_command(db), "load_seconds": LOADS.get(db),
           "target": {"recall_at_k": 0.95, "k": 30, "accepted_window": [0.950, 0.951], "ef_cap": 2048, "tool": "tune_ef.py --tests 2",
                      "final_concurrency": [2, 4, 8, 16, 24], "concurrency_duration_s": 30, "serial": "all 1,000 queries"},
           "cases": [{"case": c, "case_type": t, "flags": f} for c, t, f in CASES],
           "extra_env": EXTRA_ENV.get(db, {}),
           "tune_ef_md5": cmd(f"md5sum {TUNE} | cut -c1-32"),
           "vectordbbench_git": cmd(f"cd {cfg.REPO_DIR} && git rev-parse --short HEAD && git status --short | wc -l"),
           "client_libs": cmd(f"{cfg.REPO_DIR}/venv/bin/pip list 2>/dev/null | grep -iE '^(pymilvus|qdrant-client|redis|pyvespa|endee) '"),
           "db_server_type": cmd(f"aws ec2 describe-instances --region us-east-1 --instance-ids {cfg.DB_INSTANCE_ID} --query "
                                 "'Reservations[0].Instances[0].InstanceType' --output text")}
    if db == "redis":
        rec["redis_live_settings"] = rm.ssh(f"docker exec redis redis-cli -a {cfg.REDIS_PASSWORD} --no-auth-warning CONFIG GET search-timeout; "
                                            f"docker exec redis redis-cli -a {cfg.REDIS_PASSWORD} --no-auth-warning CONFIG GET search-on-timeout; "
                                            f"docker exec redis redis-cli -a {cfg.REDIS_PASSWORD} --no-auth-warning CONFIG GET save")[1].split("\n")
    (d / "settings.json").write_text(json.dumps(rec, indent=1))
    rm.log(f"  settings + environment recorded ({d / 'settings.json'})")


def warmup(db, sub, flags, env):
    """one unrecorded pass (label 50 %, default ef) after the start: the first queries only warm caches"""
    args = [rm.VDBB, sub, *flags, "--label-percentage", "0.5", "--dataset-with-size-type", DATASET, "--case-type",
            "LabelFilterPerformanceCase", "--k", "30", "--num-concurrency", "16", "--concurrency-duration", "30",
            "--concurrency-timeout", "3600", "--task-label", f"1m_equal_recall_{db}_warmup", "--db-label", f"{db}_equal_recall",
            "--skip-drop-old", "--skip-load", "--search-serial", "--search-concurrent"]
    t0 = time.time()
    try:
        with open(OUT / "warmup.log", "a") as fh:
            r = subprocess.run(args, cwd=rm.REPO, env=env, stdout=fh, stderr=subprocess.STDOUT, timeout=3600, start_new_session=True)
        rm.log(f"  warm-up pass: rc {r.returncode} in {time.time() - t0:.0f}s")
    except Exception as e:          # the warm-up is not a measurement: never let it stop the DB
        rm.log(f"  warm-up pass did not finish ({e!r}) - continuing")


def done(dbtag, db):
    for case, _, _ in CASES:
        f = OUT / dbtag / case / db / "state.json"
        if not f.exists() or "t2_k30" not in json.load(open(f)).get("finals", {}):
            return False
    return True


def one(dbtag, db, load, coll_override):
    rm.RUN = OUT / dbtag; (rm.RUN / db).mkdir(parents=True, exist_ok=True)
    if done(dbtag, db):
        rm.log(f"===== {dbtag}: all 4 cases done before - skipped"); return True
    sub, flags = recorded(db)
    coll = flags[flags.index("--collection-name") + 1]
    env = {**os.environ, "NUM_PER_BATCH": "1000", "DATASET_LOCAL_DIR": f"{cfg.DATASET_DIR}", "EF_CAP": "2048",
           "TUNE_T2_BUDGET": "3600", "TUNE_PROBE_TIMEOUT": "900", "TUNE_FINAL_TIMEOUT": "2400", **EXTRA_ENV.get(db, {})}
    env.pop("RESULTS_LOCAL_DIR", None)
    rm.log(f"===== {dbtag}: {sub} collection {coll}  load fresh  flags {' '.join(flags)}")
    if DRY:
        rm.log(f"  DRY: load: {load_command(db)[:230].replace(chr(10), ' ')}...")
        for case, ctype, cflags in CASES:
            rm.log(f"  DRY: {TUNE} --db {db} --sub {sub} --out {OUT / dbtag / case} --case {ctype} --tests 2 -- {' '.join(flags + cflags)}")
        return True
    ok = False
    def answers():
        try: return rm.ssh("true", timeout=30)[0] == 0
        except Exception: return False
    for _ in range(90):              # the DB server must answer (up to 15 min), else the orchestrator restarts it and resumes
        if answers():
            break
        time.sleep(10)
    else:
        rm.log("  DB server not answering for 15 min - stopping (exit 4: the orchestrator restarts it and resumes)")
        summarize(); sys.exit(4)
    try:
        rm.stop_everything(); rm.drop_caches()
        if db == "redis":
            redis_settings(True)
        rm.isolate(db); rm.wipe_test_data(db)
        cgs = rm.start_db(db); time.sleep(rm.SETTLE_S); rm.measure(db, None, "baseline", cgs)
        (OUT / dbtag / "load.command.txt").write_text(load_command(db) + "\n")
        t0 = time.time()
        with open(OUT / dbtag / "load.log", "w") as fh:
            lr = subprocess.run(["bash", "-c", f"export PATH={cfg.REPO_DIR}/venv/bin:$PATH; cd {rm.REPO} && {load_command(db)}"],
                                env=env, stdout=fh, stderr=subprocess.STDOUT, timeout=2 * 3600, start_new_session=True)
        LOADS[db] = round(time.time() - t0); rm.log(f"  loaded in {LOADS[db]}s (rc {lr.returncode})")
        if lr.returncode != 0:
            raise RuntimeError(f"load failed (rc {lr.returncode}), see {OUT / dbtag / 'load.log'}")
        rm.stop_db(db); rm.drop_caches(); cgs = rm.start_db(db)       # restart with the page cache dropped, as the RAM runs
        if db == "redis":
            redis_check()
        waited = rm.ready_full(db, coll); rm.log(f"  collection ready after {waited}s")
        time.sleep(rm.SETTLE_S); rm.measure(db, coll, "after_restart", cgs, {"ready_after_s": waited})
        try: record_settings(dbtag, db, sub, coll, flags, load)
        except Exception as e: rm.log(f"  settings record failed: {e!r} - continuing")
        warmup(db, sub, flags, env)
        results = {}
        for case, ctype, cflags in CASES:
          t0 = time.time()
          try:
            r = subprocess.run([PY, TUNE, "--db", db, "--sub", sub, "--out", str(OUT / dbtag / case), "--dataset", DATASET,
                                "--case", ctype, "--tests", "2", "--label-prefix", f"1m_equal_recall_{dbtag}_{case}", "--", *flags, *cflags],
                               cwd=str(B1M), env=env, stdout=open(OUT / dbtag / f"{case}.out", "a"), stderr=subprocess.STDOUT, timeout=3 * 3600)
          except subprocess.TimeoutExpired:
            rm.log(f"  {case}: time limit (3 h) reached - next case"); results[case] = None
            subprocess.run(["pkill", "-TERM", "-f", f"1m_equal_recall_{dbtag}_{case}"], capture_output=True); continue
          except Exception as e:
            rm.log(f"  {case}: ERROR {e!r} - next case"); results[case] = None; continue
          if True:
            st = OUT / dbtag / case / db / "state.json"
            fin = json.load(open(st)).get("finals", {}).get("t2_k30") if st.exists() else None
            results[case] = fin
            if fin:
                c16 = next((c for c in fin["conc"] if c["c"] == 16), {})
                rm.log(f"  {case}: rc {r.returncode} in {time.time() - t0:.0f}s -> ef {fin['ef']} recall {fin['recall']:.4f} "
                       f"QPS@16 {c16.get('qps', 0):.1f} p99 serial {fin['serial_p99_ms']} ms  {fin.get('note', '')}")
            else:
                rm.log(f"  {case}: rc {r.returncode} in {time.time() - t0:.0f}s -> NO result (see {case}.out)")
            if r.returncode == 3:          # tune_ef: the DB seems down - stop this DB, the resume continues it
                raise RuntimeError(f"{case}: DB down during tuning")
        try:
            rm.measure(db, coll, "after_tuning", cgs)
        except Exception as e:
            rm.log(f"  RAM after tuning not measured: {e!r}")
        ok = all(results.values())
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


def summarize():
    import csv
    rows = ["| DB | case | ef for 0.95 | recall | nDCG | QPS c16 | QPS c2 / c4 / c8 / c24 | p99 c16 ms | serial p99 ms | note |",
            "|---|---|---|---|---|---|---|---|---|---|"]
    paths, csvrows = [], []
    for dbtag, db, _, _ in DBS:
        for case, _, _ in CASES:
            st = OUT / dbtag / case / db / "state.json"
            state = json.load(open(st)) if st.exists() else {}
            fin = state.get("finals", {}).get("t2_k30")
            trail = sorted(((int(k.split("_ef")[1]), v) for k, v in state.get("probes", {}).items() if k.startswith("recall_k30_ef")))
            paths.append(f"- {dbtag} {case}: " + (", ".join(f"ef {e} -> {r:.4f}" for e, r in trail) if trail else "no probes"))
            if not fin:
                rows.append(f"| {dbtag} | {case} | - | not measured | | | | | | |"); continue
            q = {c["c"]: c for c in fin["conc"]}
            rows.append(f"| {dbtag} | {case} | {fin['ef']} | {fin['recall']:.4f} | {fin.get('ndcg', '')} | {q.get(16, {}).get('qps', 0):.1f} | "
                        f"{q.get(2, {}).get('qps', 0):.0f} / {q.get(4, {}).get('qps', 0):.0f} / {q.get(8, {}).get('qps', 0):.0f} / "
                        f"{q.get(24, {}).get('qps', 0):.0f} | {q.get(16, {}).get('p99_ms', '')} | {fin['serial_p99_ms']} | {fin.get('note', '')} |")
            for c in fin["conc"]:
                csvrows.append({"dbtag": dbtag, "case": case, "ef": fin["ef"], "recall": fin["recall"], "ndcg": fin.get("ndcg"),
                                "serial_p99_ms": fin["serial_p99_ms"], "serial_p95_ms": fin.get("serial_p95_ms"), "concurrency": c["c"],
                                "qps": c["qps"], "p99_ms": c["p99_ms"], "p95_ms": c.get("p95_ms"), "avg_ms": c.get("avg_ms"),
                                "failed_calls": fin.get("failed_calls"), "note": fin.get("note", ""), "result_file": fin.get("result_file")})
    (OUT / "summary.md").write_text("# equal-recall - 1M filters at recall@30 >= 0.95 (c7i.2xlarge)\n\nOnly the search depth changes (ef / hnsw_ef / "
        "ef_runtime), ef cap 2,048; every DB keeps its default filter strategy. Settings and versions per DB: <dbtag>/settings.json, "
        "<dbtag>/<db>/environment.txt.\n\n" + "\n".join(rows) + "\n\n## ef search path (recall@30 per probe)\n\n" + "\n".join(paths) + "\n")
    if csvrows:
        with open(OUT / "summary.csv", "w", newline="") as fh:
            w = csv.DictWriter(fh, list(csvrows[0])); w.writeheader(); w.writerows(csvrows)
    rm.RUN = None; rm.log(f"summary: {OUT / 'summary.md'}, {OUT / 'summary.csv'}")


rm.RUN = None
rm.log(f"##### equal-recall 1M filters at equal recall (0.95): {len(DBS)} DBs x {len(CASES)} cases -> {OUT}")
allok = True
for dbtag, db, restore, co in DBS:
    if not ONLY or dbtag in ONLY:
        allok = one(dbtag, db, restore, co) and allok
summarize()
sys.exit(0 if allok else 1)
