#!/usr/bin/env python3
"""ef_search tuning for the dense plots (one DB per call; the DB must be up and warmed up).

  Test 1  Recall vs Top-K at ~2,000 QPS:  for every k, find the ef where QPS at concurrency 16 is 2,000 - 2,060 (never below 2,000),
          then one final run (serial recall + 30 s concurrent QPS) at that ef.
  Test 2  QPS and P99 vs concurrency at ~95 % recall (k 30): find the SMALLEST ef with recall >= 0.950
          (accepted window 0.950 - 0.951), then one final run at concurrency 2,4,8,16,24 (30 s each).

Probes are short VectorDBBench runs used only to choose ef (QPS probe: concurrent only, 15 s; recall probe: serial only,
all 1,000 queries). Only the final runs are reported. ef never goes below k (ef < k is not a valid HNSW search) nor above
the DB's maximum (Endee 1024; the others have no hard limit -> EF_CAP, default 10000).

Everything a DB runs is appended to <out>/logs/<db>.log (full VectorDBBench output + every decision). Finished targets
are kept in <out>/<db>/state.json, so a rerun resumes where it stopped.

usage: tune_ef.py --db DB --sub SUBCOMMAND --out DIR --dataset NAME --case CASE [--tests 1,2] -- <base flags of the DB>
"""
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.normpath(_os.path.join(_os.path.dirname(_os.path.abspath(__file__)), ".")))
import cfg  # noqa: E402  (settings from config.sh)
import argparse, json, math, os, re, signal, subprocess, sys, time
from datetime import datetime

EF_FLAG = {"endee": "--ef-search", "milvus": "--ef-search", "qdrant": "--hnsw-ef", "vespa": "--ef-search", "redis": "--ef-runtime"}
EF_MAX = {"endee": 1024}                    # endee client: MAX_EF_SEARCH_ALLOWED = 1024
QPS_TARGET, QPS_TOL = 2000.0, 0.03
QPS_HI = QPS_TARGET * (1 + QPS_TOL)         # window 2,000 - 2,060: never below 2,000
QPS_AIM = (QPS_TARGET + QPS_HI) / 2           # aim at the middle of the window
_T = float(os.environ.get("TUNE_RECALL_TARGET", "0.950"))   # test 2 recall target (default 0.950)
REC_LO, REC_HI = _T, round(_T + 0.001, 3)
TOPKS = [10, 30, 50, 100]
CONCS = [2, 4, 8, 16, 24]
REC_K = 30
PROBE_DUR, FINAL_DUR = 15, 30
MAX_PROBES = 16
# time limits (s): one VectorDBBench run, and the whole ef search of one target (then the best ef so far is used)
PROBE_TIMEOUT = int(os.environ.get("TUNE_PROBE_TIMEOUT", "900"))
FINAL_TIMEOUT = int(os.environ.get("TUNE_FINAL_TIMEOUT", "2400"))
T1_BUDGET = int(os.environ.get("TUNE_T1_BUDGET", "2700"))      # per k
T2_BUDGET = int(os.environ.get("TUNE_T2_BUDGET", "3600"))
EXIT_DB_DOWN = 3              # several runs in a row failed: the caller checks / restarts the DB and calls again (resumes)

ap = argparse.ArgumentParser()
ap.add_argument("--db", required=True); ap.add_argument("--sub", required=True); ap.add_argument("--out", required=True)
ap.add_argument("--dataset", required=True); ap.add_argument("--case", required=True)
ap.add_argument("--tests", default="1,2"); ap.add_argument("--label-prefix", default="10m")
ap.add_argument("flags", nargs=argparse.REMAINDER)
a = ap.parse_args()
flags = [f for f in a.flags if f != "--"]
DB = a.db
EF_CAP = EF_MAX.get(DB, int(os.environ.get("EF_CAP", "10000")))
VDBB = cfg.VDBB
REPO = cfg.REPO_DIR
D = os.path.join(a.out, DB); os.makedirs(D, exist_ok=True); os.makedirs(os.path.join(a.out, "logs"), exist_ok=True)
DBLOG = os.path.join(a.out, "logs", f"{DB}.log")
STATE_F = os.path.join(D, "state.json")
state = json.load(open(STATE_F)) if os.path.exists(STATE_F) else {"probes": {}, "finals": {}}


def save():
    json.dump(state, open(STATE_F + ".tmp", "w"), indent=1); os.replace(STATE_F + ".tmp", STATE_F)


def log(msg):
    line = f"[{datetime.now():%F %T}] {DB}: {msg}"
    print(line, flush=True)
    with open(DBLOG, "a") as fh:
        fh.write(line + "\n")


def with_ef(ef):
    out, i, f = [], 0, EF_FLAG[DB]
    while i < len(flags):
        if flags[i] == f:
            i += 2; continue
        out.append(flags[i]); i += 1
    return out + [f, str(ef)]


CHILD = {"p": None}
FAILS = {"n": 0}


def _kill_child():
    p = CHILD["p"]
    if p and p.poll() is None:
        for sig in (signal.SIGTERM, signal.SIGKILL):
            try:
                os.killpg(p.pid, sig)
            except ProcessLookupError:
                return
            try:
                p.wait(timeout=30); return
            except subprocess.TimeoutExpired:
                pass


def _on_term(signum, frame):
    log(f"stopped by signal {signum} - killing the running VectorDBBench process group")
    _kill_child(); sys.exit(143)


signal.signal(signal.SIGTERM, _on_term); signal.signal(signal.SIGHUP, _on_term)


def run(name, ef, k, concs, serial, concurrent, dur):
    """VectorDBBench run with one retry -> metrics dict, or None. 3 failed runs in a row -> exit EXIT_DB_DOWN."""
    for attempt in (1, 2):
        r = _run_once(name if attempt == 1 else f"{name}_retry", ef, k, concs, serial, concurrent, dur)
        if r == "TIMEOUT":    # too slow at this ef: not a DB failure, and a retry would only be slow again
            return "TIMEOUT"
        if r is not None:
            FAILS["n"] = 0; return r
        FAILS["n"] += 1
        if FAILS["n"] >= 3:
            log(f"{FAILS['n']} runs in a row failed - the DB may be down; exiting with code {EXIT_DB_DOWN}")
            sys.exit(EXIT_DB_DOWN)
        if attempt == 1:
            log("  retrying once in 30 s"); time.sleep(30)
    return None


def _run_once(name, ef, k, concs, serial, concurrent, dur):
    """one VectorDBBench search run -> metrics dict (None on failure / timeout). Output appended to the DB log."""
    tl = f"{a.label_prefix}_{DB}_tune_{name}"
    args = [VDBB, a.sub, *with_ef(ef), "--dataset-with-size-type", a.dataset, "--case-type", a.case, "--k", str(k),
            "--num-concurrency", ",".join(map(str, concs)), "--concurrency-duration", str(dur), "--concurrency-timeout", "3600",
            "--task-label", tl, "--db-label", f"{DB}_tune", "--skip-drop-old", "--skip-load",
            "--search-serial" if serial else "--skip-search-serial",
            "--search-concurrent" if concurrent else "--skip-search-concurrent"]
    env = {**os.environ, "NUM_PER_BATCH": "1000", "DATASET_LOCAL_DIR": os.environ.get("DATASET_LOCAL_DIR", f"{cfg.DATASET_DIR}")}
    env.pop("RESULTS_LOCAL_DIR", None)
    t0 = time.time()
    tmo = FINAL_TIMEOUT if name.startswith("final") else PROBE_TIMEOUT
    out_f = os.path.join(D, f"{name}.out")
    with open(DBLOG, "a") as fh:
        fh.write(f"\n----- {datetime.now():%F %T} RUN {name}: ef={ef} k={k} conc={concs} serial={serial} concurrent={concurrent} dur={dur} timeout={tmo}s\n")
        fh.write(" ".join(args) + "\n"); fh.flush()
    with open(out_f, "w") as of:   # own process group: a timeout kills VectorDBBench AND its worker processes
        CHILD["p"] = subprocess.Popen(args, cwd=REPO, env=env, stdout=of, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            CHILD["p"].wait(timeout=tmo); timed_out = False
        except subprocess.TimeoutExpired:
            timed_out = True; _kill_child()
    text = open(out_f, errors="replace").read()
    with open(DBLOG, "a") as fh:
        fh.write(text); fh.flush()
    if timed_out:
        log(f"  {name}: TIMEOUT after {tmo}s - killed (too slow at ef {ef})"); return "TIMEOUT"
    m = re.findall(r"write results to disk (\S+\.json)", text)
    errs = text.count("search_embedding error")
    if not m or not os.path.exists(m[-1]):
        log(f"  {name}: FAILED (no result file, rc={CHILD['p'].returncode})"); return None
    r = json.load(open(m[-1]))["results"][0]["metrics"]
    if (serial and r["recall"] == 0) or (concurrent and r["qps"] == 0) or errs > 20:
        log(f"  {name}: FAILED (recall {r['recall']}, qps {r['qps']}, {errs} failed search calls)"); return None
    ms = lambda x: round(x * 1e3, 3)  # noqa: E731
    out = {"ef": ef, "k": k, "recall": r["recall"], "ndcg": r["ndcg"], "qps": r["qps"],
           "serial_p99_ms": ms(r["serial_latency_p99"]), "serial_p95_ms": ms(r["serial_latency_p95"]),
           "conc": [{"c": c, "qps": q, "p99_ms": ms(p99), "p95_ms": ms(p95), "avg_ms": ms(av)} for c, q, p99, p95, av in
                    zip(r.get("conc_num_list", []), r.get("conc_qps_list", []), r.get("conc_latency_p99_list", []),
                        r.get("conc_latency_p95_list", []), r.get("conc_latency_avg_list", []))],
           "failed_calls": errs, "seconds": round(time.time() - t0), "result_file": m[-1]}
    json.dump(out, open(os.path.join(D, f"{name}.json"), "w"), indent=1)
    return out


def probe(kind, k, ef):
    key = f"{kind}_k{k}_ef{ef}"
    if key in state["probes"]:
        v = state["probes"][key]; log(f"  probe {key}: {v:.4f} (cached)"); return v
    if kind == "qps":
        r = run(f"probe_{key}", ef, k, [16], serial=False, concurrent=True, dur=PROBE_DUR); v = r and r != "TIMEOUT" and r["qps"]
    else:
        r = run(f"probe_{key}", ef, k, [16], serial=True, concurrent=False, dur=PROBE_DUR); v = r and r != "TIMEOUT" and r["recall"]
    if r == "TIMEOUT":
        return "TIMEOUT"
    if v is None:
        return None
    state["probes"][key] = v; save()
    log(f"  probe {key}: {v:.4f}  ({r['seconds']}s)")
    return v


def interp(lo, flo, hi, fhi, target, logscale):
    """ef between lo and hi where f crosses target (log-log for QPS, linear for recall), strictly inside (lo, hi)."""
    if hi - lo <= 1:
        return None
    try:
        if logscale:
            x = math.exp(math.log(lo) + (math.log(target) - math.log(flo)) * (math.log(hi) - math.log(lo)) / (math.log(fhi) - math.log(flo)))
        else:
            x = lo + (target - flo) * (hi - lo) / (fhi - flo)
    except (ValueError, ZeroDivisionError):
        x = (lo + hi) / 2
    x = int(round(x))
    if not lo < x < hi:
        x = (lo + hi) // 2
    # keep moving even if the interpolation hugs one end
    return min(max(x, lo + 1), hi - 1)


def in_qps_window(q):
    return QPS_TARGET <= q <= QPS_HI


def best_above(seen):
    """ef to use when the window was not hit: the one with the lowest QPS that is still >= 2,000; else the fastest."""
    ok = [e for e in seen if seen[e] >= QPS_TARGET]
    return min(ok, key=lambda e: seen[e]) if ok else max(seen, key=lambda e: seen[e])


def tune_qps(k, start):
    """ef where QPS(c=16) is 2,000 - 2,060 (never below 2,000). Returns (ef, note)."""
    lo = hi = None            # lo: ef with QPS above the window (need more ef); hi: ef with QPS below 2,000 (need less ef)
    seen = {}
    ef = min(max(start, k), EF_CAP)
    t0 = time.time()
    for _ in range(MAX_PROBES):
        if seen and time.time() - t0 > T1_BUDGET:
            best = best_above(seen)
            return best, f"time budget reached, using ef {best} -> {seen[best]:.0f} QPS"
        q = probe("qps", k, ef)
        if q == "TIMEOUT":
            q = 0.0               # far too slow: QPS below the target, go to a lower ef
        if q is None:
            if not seen:
                return None, "probe failed"
            best = best_above(seen)
            return best, f"probe at ef {ef} failed, using ef {best} -> {seen[best]:.0f} QPS"
        seen[ef] = q
        if in_qps_window(q):
            return ef, ""
        if q > QPS_HI:
            lo = ef if lo is None or ef > lo else lo
            if ef >= EF_CAP:
                return ef, f"QPS still {q:.0f} at the maximum ef {EF_CAP}"
            nxt = min(ef * 2, EF_CAP) if hi is None else interp(lo, seen[lo], hi, seen[hi], QPS_AIM, True)
        else:
            hi = ef if hi is None or ef < hi else hi
            if ef <= k:
                return ef, f"max reachable: {q:.0f} QPS at the lowest ef (= k = {k})"
            nxt = max(ef // 2, k) if lo is None else interp(lo, seen[lo], hi, seen[hi], QPS_AIM, True)
        if nxt is None:      # lo and hi are neighbours: keep QPS above 2,000 -> the lower ef (lo)
            return lo, f"no ef gives 2,000-{QPS_HI:.0f}: ef {lo} -> {seen[lo]:.0f}, ef {hi} -> {seen[hi]:.0f} QPS; kept above 2,000"
        ef = nxt
    best = best_above(seen)
    return best, f"probe limit reached, using ef {best} -> {seen[best]:.0f} QPS"


def tune_recall(k, start):
    """smallest ef with recall >= 0.950. Returns (ef, note)."""
    lo = hi = None            # lo: recall < 0.950 ; hi: recall >= 0.950
    seen = {}
    top = EF_CAP              # lowered when a probe is too slow: nothing at or above a too-slow ef is tried again
    ef = min(max(start, k), EF_CAP)
    t0 = time.time()
    for _ in range(MAX_PROBES + 4):
        if seen and time.time() - t0 > T2_BUDGET:
            log("  time budget reached"); break
        r = probe("recall", k, ef)
        if r == "TIMEOUT":
            top = min(top, ef - 1)
            log(f"  recall probe too slow at ef {ef} - searching below it only")
            if hi is None and lo is not None and top > lo:
                ef = (lo + top + 1) // 2; continue
            if lo is None and ef > k:
                ef = max(ef // 2, k); continue
            if hi is None:
                return (lo if lo is not None else ef), f"recall 0.950 not reached below the too-slow ef {top + 1}" + (
                    f": best {seen[lo]:.4f} at ef {lo}" if lo is not None else "")
            break
        if r is None:
            if not seen:
                return None, "probe failed"
            log(f"  probe at ef {ef} failed (too slow?) - using the probes so far"); break
        seen[ef] = r
        if r >= REC_LO:
            hi = ef if hi is None or ef < hi else hi
            if ef <= k:
                break
            nxt = max(ef // 2, k) if lo is None else interp(lo, seen[lo], hi, seen[hi], REC_LO, False)
        else:
            lo = ef if lo is None or ef > lo else lo
            if ef >= top:
                return ef, (f"max ef {EF_CAP} reached" if top == EF_CAP else f"ef {top + 1} too slow") + f": recall {r:.4f} (< 0.950) at ef {ef}"
            nxt = min(ef * 2, top) if hi is None else interp(lo, seen[lo], hi, seen[hi], REC_LO, False)
        if nxt is None:
            break
        ef = nxt
    if hi is None:
        best = max(seen, key=seen.get); return best, f"recall 0.950 not reached, best {seen[best]:.4f} at ef {best} (max ef tried {max(seen)})"
    note = "" if seen[hi] <= REC_HI else f"no ef gives 0.950-0.951: ef {hi} -> {seen[hi]:.4f}" + (
        f", ef {lo} -> {seen[lo]:.4f}" if lo is not None else "")
    return hi, note


tests = a.tests.split(",")
log(f"===== start: tests {tests}, ef cap {EF_CAP}, QPS {QPS_TARGET:.0f}-{QPS_HI:.0f} at c=16, recall {REC_LO}-{REC_HI} at k={REC_K}")

def test1():
  for pass_ in (1, 2):         # pass 2 retries the targets that failed in pass 1
    start = 128
    for k in TOPKS:
      try:
        key = f"t1_k{k}"
        if key in state["finals"]:
            if pass_ == 1:
                log(f"test 1 k={k}: done before (ef {state['finals'][key]['ef']})")
            start = state["finals"][key]["ef"]; continue
        if pass_ == 2:
            log(f"test 1 k={k}: second attempt")
        log(f"test 1 k={k}: searching ef for {QPS_TARGET:.0f} QPS (start ef {start})")
        ef, note = tune_qps(k, start)
        if ef is None:
            log(f"test 1 k={k}: FAILED ({note})"); continue
        res = None; tries = 0
        for attempt in range(3):       # the final run must land in the window too (QPS varies a little run to run)
            res = run(f"final_t1_k{k}_ef{ef}_a{attempt}", ef, k, [16], serial=True, concurrent=True, dur=FINAL_DUR)
            res = None if res == "TIMEOUT" else res; tries = attempt + 1
            if res is None or in_qps_window(res["qps"]):
                break
            if note:                   # no ef lands inside the window: the final must still be >= 2,000 (never below)
                if res["qps"] >= QPS_TARGET or ef <= k:
                    break
                log(f"  final at ef {ef}: {res['qps']:.0f} QPS below 2,000 -> same ef measured again")
                continue
            log(f"  final at ef {ef}: {res['qps']:.0f} QPS outside 2,000-{QPS_HI:.0f} -> adjusting")
            state["probes"][f"qps_k{k}_ef{ef}"] = res["qps"]; save()
            ef, note = tune_qps(k, ef + (1 if res["qps"] > QPS_HI else -1))
        if res is None:
            log(f"test 1 k={k}: final run FAILED"); continue
        # the note always describes the FINAL run (that is what is reported), not an earlier probe
        fq = res["qps"]
        if in_qps_window(fq):
            note = ""
        elif fq < QPS_TARGET and ef <= k:
            note = f"max reachable: {fq:.0f} QPS at the lowest ef (= k = {k})"
        elif fq > QPS_HI and ef <= k:
            note = f"{fq:.0f} QPS at the lowest ef (= k = {k}); this DB is at the 2,000 edge here"
        else:
            note = f"final QPS {fq:.0f} outside 2,000-{QPS_HI:.0f} after {tries} final run(s)" + (f" ({note})" if note else "")
        state["finals"][key] = {**res, "note": note}; save(); start = ef
        log(f"test 1 k={k}: FINAL ef {ef}  recall {res['recall']:.4f}  QPS {res['qps']:.1f}  {note}")
      except Exception as e:   # one k must not stop the others
        log(f"test 1 k={k}: ERROR {e!r} - continuing with the next k")

def test2():
    for pass_ in (1, 2):
        _test2(pass_)


def _test2(pass_):
    key = f"t2_k{REC_K}"
    if key in state["finals"]:
        if pass_ == 1:
            log(f"test 2: done before (ef {state['finals'][key]['ef']})")
    else:
        log(f"test 2: searching the smallest ef with recall >= {REC_LO} at k={REC_K}")
        ef, note = tune_recall(REC_K, 128)
        if ef is None:
            log(f"test 2: FAILED ({note})")
        else:
            res = run(f"final_t2_k{REC_K}_ef{ef}", ef, REC_K, CONCS, serial=True, concurrent=True, dur=FINAL_DUR)
            res = None if res == "TIMEOUT" else res
            if res is None:
                log("test 2: final run FAILED")
            else:
                if not note and not REC_LO <= res["recall"] <= REC_HI:
                    note = f"final recall {res['recall']:.4f} differs from the probe"
                state["finals"][key] = {**res, "note": note}; save()
                log(f"test 2: FINAL ef {ef}  recall {res['recall']:.4f}  " +
                    "  ".join(f"c{c['c']}: {c['qps']:.0f} QPS p99 {c['p99_ms']:.1f} ms" for c in res["conc"]) + f"  {note}")

for t, fn in (("1", "test1"), ("2", "test2")):
    if t in tests:
        try:
            globals()[fn]()
        except Exception as e:
            log(f"test {t}: ERROR {e!r} - continuing")
log("===== done")
