# 2. Speed against recall

For each database setup, 8 search depths (30, 50, 80, 128, 200, 320, 512, 1024), each run three times after the first load and three times after a reload. Nothing is averaged.
10M first (collections restored from S3 on the 64 GB machine), then 1M (loaded fresh on the 16 GB machine). The script switches the database server's instance type itself.

```bash
./run.sh                   # both sizes
SCALES=1m ./run.sh         # one size
DRY_RUN=1 ./run.sh         # show the plan, change nothing
```

**Needs:** S3 backups of the 10M collections, AWS permissions, the recorded commands of test 3.
**Results:** `results/speed_vs_recall/run/sweep/<1m|10m>/` (`runs.csv` has every run, `summary.md` the best run per search depth).

## Files

| File | What it is |
|---|---|
| `run.sh` | starts it |
| `speed_vs_recall.sh` | the driver: checks, switches the machine, runs, cleans up |
| `speed_vs_recall.py` | does the measuring |
| `helpers.sh` | small functions for the driver (machine switching, waiting) |
