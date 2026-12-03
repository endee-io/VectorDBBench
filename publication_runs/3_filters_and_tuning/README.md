# 3. Filters and search-depth tuning

Label filters (0.1 % to 50 % of the documents match) and number-range filters. One collection per database, loaded once with a label field, 2 passes per filter.
The tuning measures recall against Top-K at about 2,000 queries per second, and speed against the number of clients at 95 % recall.

```bash
./run.sh 1m               # Cohere 1M, every database
./run.sh 10m              # Cohere 10M, one database after the other
./run.sh tune-10m         # tuning on the 10M collections that ./run.sh 10m left in place (tune-1m for 1M)
DBS="endee qdrant" ./run.sh 1m     # only some databases        SMOKE=1 ./run.sh 1m     quick check on 100K (the number-range pass fails there: only the 1M and 10M datasets have its ground truth)
```

```bash
./backup_10m.sh           # after ./run.sh 10m: back the 10M collections up to S3 (needed by tests 2, 4, 5, 6)
```

**Needs:** the dataset (for 10M also its label and number-range files), about 200 GB free on the database server at 10M. At 10M, Redis snapshots are switched off during the run and on again at the end.
**Results:** `results/runs/filter_1m/` and `results/runs/filter_10m/` (`passes.csv`, `summary.md`, `commands_<db>.txt`, logs). Tuning results are in their `tune/` folder.

## Files

| File | What it is |
|---|---|
| `run.sh` | starts it |
| `filters.sh` | loads, runs every filter, tunes; used for both sizes |
| `filters_10m.sh` | wraps filters.sh for 10M: checks, Redis snapshots off, results table |
| `backup_10m.sh` | after `./run.sh 10m`: backs up the 10M collections to S3 for tests 2, 4, 5 and 6 |
