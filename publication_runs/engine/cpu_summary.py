#!/usr/bin/env python3
"""Summarise cpu_<pass>_{server,client}.vmstat files of a run dir into cpu_usage.csv / cpu_usage.md.
busy% = 100 - idle. 'peak30' = mean busy% over the busiest 30 consecutive seconds (~ the 16-thread throughput phase)."""
import csv, glob, os, sys
run = sys.argv[1]; rows = []
def busy(path):
    vals = []
    for line in open(path, errors="ignore"):
        f = line.split()
        if len(f) >= 15 and f[0].isdigit():
            vals.append(100 - int(f[14]))   # column 15 = id (idle %)
    if not vals: return None, None
    win = max(sum(vals[i:i + 30]) / len(vals[i:i + 30]) for i in range(max(1, len(vals) - 29)))
    return round(sum(vals) / len(vals), 1), round(win, 1)
for f in sorted(glob.glob(os.path.join(run, "*", "*", "cpu_*_server.vmstat"))):
    d = os.path.dirname(f); db, label = d.split(os.sep)[-2:]; step = os.path.basename(f)[4:-len("_server.vmstat")]
    s_avg, s_peak = busy(f); c_avg, c_peak = busy(f.replace("_server.", "_client."))
    rows.append(dict(db=db, config=label, pass_=step, server_cpu_avg=s_avg, server_cpu_peak30=s_peak, client_cpu_avg=c_avg, client_cpu_peak30=c_peak))
cols = ["db", "config", "pass_", "server_cpu_avg", "server_cpu_peak30", "client_cpu_avg", "client_cpu_peak30"]
with open(os.path.join(run, "cpu_usage.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, fieldnames=cols); w.writeheader(); w.writerows(rows)
md = ["| config | pass | DB host CPU busy % (avg / busiest 30 s) | client CPU busy % (avg / busiest 30 s) |", "|---|---|---|---|"]
md += [f"| `{r['config']}` | {r['pass_']} | {r['server_cpu_avg']} / {r['server_cpu_peak30']} | {r['client_cpu_avg']} / {r['client_cpu_peak30']} |" for r in rows]
open(os.path.join(run, "cpu_usage.md"), "w").write("# CPU usage during each pass (8 cores each)\n\n" + "\n".join(md) + "\n")
print(f"cpu summary: {len(rows)} passes")
