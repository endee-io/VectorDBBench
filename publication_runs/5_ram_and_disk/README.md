# 5. Memory and disk

Every database measured the same way: empty, after the load, after the first search, after a restart with the page cache dropped (cold), and two steady passes. Disk is the size of the data folder (Redis after a forced save).
At 10M the collections are restored from S3 instead of loaded.

```bash
./run.sh 1m                          # loads each collection fresh
./run.sh 10m --dbs "endee qdrant"    # restores from S3, only these databases
./run.sh plan 10m                    # shows what would run
./run.sh restore                     # after a crash: put every database's own data back
```

**Results:** `results/ram_and_disk/ram_1m/` and `ram_10m/` (`summary.md`, `phases.csv`, raw files per phase).

## Files

| File | What it is |
|---|---|
| `run.sh` | starts it; the measuring code is in `engine/ram_disk/` |
