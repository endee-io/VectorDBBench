# 8. Hybrid search, MS MARCO (8.8M documents)

The same as test 7 on MS MARCO, for Endee, Milvus, Qdrant and Vespa (Redis does not run this dataset). The collections are large: keep at least 150 GB free on the database server.

```bash
./run.sh                        # all databases
./run.sh --only endee,qdrant    # some          ./run.sh --dry-run     the plan
```

**Needs:** the MS MARCO data in `~/data`.
**Results:** `results/hybrid_msmarco/run/`.

## Files

| File | What it is |
|---|---|
| `run.sh` | starts it |
| `hybrid_msmarco.py` | loads and searches each database |
| `memory.py` | measures memory and disk |
| `collect.py` | builds the result tables |
