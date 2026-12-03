# 7. Hybrid search, Quora (522K documents)

Dense plus sparse (BM25 and SPLADE) search with the hybrid benchmark tool. One collection per database; memory and disk measured before the load, after it and after the searches.

```bash
./run.sh                        # all databases
./run.sh --only endee,qdrant    # some          ./run.sh --dry-run     the plan
```

**Needs:** `setup/1_client.sh` (installs the hybrid tool) and the Quora data in `~/data/beir_quora`.
**Results:** `results/hybrid_quora/run/` (tables from `collect.py`, logs).

## Files

| File | What it is |
|---|---|
| `run.sh` | starts it |
| `hybrid_quora.py` | loads and searches each database |
| `memory.py` | measures memory and disk |
| `collect.py` | builds the result tables |
