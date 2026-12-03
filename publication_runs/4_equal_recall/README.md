# 4. Filters at equal recall

Four filter cases (label 50 %, 10 %, 5 % and number-range 50 %). For each database the search depth is first tuned to recall 0.95 at Top-K 30, then speed and p99 are measured there with 2 to 24 clients.

```bash
./run.sh 1m                  # loads the 1M collections fresh
./run.sh 10m                 # restores the 10M collections from S3
./run.sh 1m endee milvus     # only some databases (default: all five)        DRY_RUN=1 ./run.sh 1m     plan only
```

**Needs:** the recorded commands of test 3; for 10M also the S3 backups.
**Results:** `results/equal_recall_1m/` and `results/equal_recall_10m/`.

## Files

| File | What it is |
|---|---|
| `run.sh` | starts it |
| `equal_recall_1m.py, equal_recall_10m.py` | tune each database to recall 0.95, then measure |
