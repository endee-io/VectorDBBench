# 6. Machine size

Does the 10M collection of each database run on a smaller machine? The database server is switched to a 16 GB and then a 32 GB machine, every database is restored from S3 and measured (one cold and two warm passes), then the server goes back to 64 GB.
It also re-measures Milvus disk and the Endee page cache, and checks Vespa disk before and after a forced flush.

```bash
./run.sh                           # both machines and the 64 GB checks
TIERS="c7i.2xlarge" ./run.sh       # only the 16 GB machine
DRY_RUN=1 ./run.sh                 # walk through, change nothing
```

**Needs:** S3 backups, AWS permissions to stop, start and resize the database server, and the results of tests 1, 3 and 7 (for the Milvus disk check).
**Results:** `results/machine_size/run/` (`SUMMARY.md`, `summary.csv`). The server is always switched back to 64 GB, also after an error.

## Files

| File | What it is |
|---|---|
| `run.sh` | starts it |
| `machine_size.sh` | the driver: switches the machine, runs every database on it |
| `summarize.py` | builds `SUMMARY.md` and `summary.csv` |
| `page_cache_check.py` | how much of Endee's data sits in the page cache |
| `vespa_flush_check.py` | Vespa disk before and after a forced flush |
| `milvus_disk_check.sh` | re-measures Milvus disk (1M and Quora) |
