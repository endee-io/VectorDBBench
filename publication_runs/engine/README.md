# engine

Shared code that the tests call. Nothing here is started directly.

## Files

| File | What it is |
|---|---|
| `settings.sh, lib.sh` | shell settings and functions used by tests 1 and 3 (start a database, run a step, check memory) |
| `endee_tmux.sh` | restarts Endee inside its tmux session |
| `tune_ef.py` | finds the search depth for a recall or speed target |
| `footprint.py` | memory and disk of one collection |
| `reset_db.py` | deletes a collection |
| `ram_disk/` | the memory and disk measurement of test 5 |
| `collect_dense.py, collect_filters.py, make_results.py, cpu_summary.py` | turn result files into tables |
| `cfg.py` | gives the Python scripts the settings from `config.sh` |
