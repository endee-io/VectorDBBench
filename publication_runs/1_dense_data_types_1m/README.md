# 1. Dense search, every data type (1M)

Cohere 1M vectors (768 dimensions, cosine), Top-K 30, 16 clients. One collection per data type; each is loaded once and searched three times.

```bash
./run.sh qdrant            # or endee | endee-search | milvus | redis | vespa | all
LABELS=float16 ./run.sh redis     # only one data type
```

`endee-search` repeats the searches on the Endee collections that are already loaded.

**Needs:** the 1M dataset and the databases set up.
**Results:** `results/runs/dense_1m/` (`summary.csv`, `passes.csv`, `RESULTS.md`, one folder per data type with the full logs).

## Files

| File | What it is |
|---|---|
| `run.sh` | starts one database, or all |
| `redis.sh, vespa.sh, qdrant.sh, milvus.sh` | the data types of each database, one by one |
| `endee.sh, endee_search.sh` | Endee: load and search, and search only |
