#!/usr/bin/env python3
"""
Measures the RAM Redis uses for vector indexes that are already loaded (no insert, no benchmark run): the
Redis equivalent of measure_collection_ram.py (Endee) and the Qdrant / Vespa / Milvus RAM scripts.

  export REDIS_PASSWORD="..."                                     (same as for the benchmark script)
  python measure_redis_ram.py                                     every index, as found now (no restart)
  python measure_redis_ram.py VectorDBBench768D1MF16              only this index
  python measure_redis_ram.py --restart VectorDBBench768D1MF16
        docker restart redis (it saves a snapshot first), wait until Redis has reloaded the snapshot and rebuilt
        the index, wait until the RAM has settled, then measure ("after restart, before any search": the same
        idea as Endee's restart + object fetch). Needs persistence (RDB / AOF), otherwise the data is gone.
  python measure_redis_ram.py --restart --drop-caches VectorDBBench768D1MF16
        also empty the board's file cache after the restart

Redis keeps everything in memory: the documents (hashes with the vectors) and every index. So the process and
Redis-wide figures cover all indexes and their documents together: for per-index numbers keep only the measured
index (and its documents) in Redis (the script warns if there are more).

Per index (FT.INFO): documents, indexing progress, vector type / dimension / algorithm, and Redis's own
vector index size ("collection RAM") and total index size. Redis-wide (INFO): used_memory (all data), dataset,
peak, RSS, fragmentation, number of keys, last snapshot status. Data dir = du of the persistence folder.
Process (from /proc of the processes in the Redis container, the same as the benchmark script): redis-server
RES, private, shared, swap (VmSwap, not part of RES) and private + swap. Board (free): used, available, swap.

Uses the settings and code of run_redis_benchmark_with_ram_and_temp_with_sudo_reboot.py (same folder):
SERVER_SSH, REDIS_HOST/PORT, REDIS_PASSWORD, DB_CONTAINER, REDIS_DATA_DIR. Results are added to OUTPUT_CSV,
one row per index.
"""
import argparse
import csv
import os
import sys
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run_redis_benchmark_with_ram_and_temp_with_sudo_reboot as rb  # noqa: E402

OUTPUT_CSV = os.path.join(HERE, "redis_collection_ram_results.csv")


def _find_after(value, key):
    """Value that follows `key` anywhere in FT.INFO's nested lists / dicts, or None."""
    if isinstance(value, dict):
        for k, v in value.items():
            if str(k) == key:
                return v
            found = _find_after(v, key)
            if found is not None:
                return found
    elif isinstance(value, (list, tuple)):
        for i, item in enumerate(value):
            if str(item) == key and i + 1 < len(value):
                return value[i + 1]
            found = _find_after(item, key)
            if found is not None:
                return found
    return None


def vector_field(name):
    """(vector type, dimension, algorithm, distance) of the index's vector field, from FT.INFO."""
    try:
        info = rb._redis().ft(name).info()
    except Exception:  # noqa: BLE001
        return None, None, None, None
    attrs = _find_after(info, "attributes") or info
    return (_find_after(attrs, "data_type"), _find_after(attrs, "dim"), _find_after(attrs, "algorithm"),
            _find_after(attrs, "distance_metric"))


def redis_extra():
    """Number of keys and the last snapshot's status / time from INFO, or {}."""
    try:
        r = rb._redis()
        persistence = r.info("persistence")
        return {"keys": r.dbsize(),
                "rdb_last_bgsave_status": persistence.get("rdb_last_bgsave_status"),
                "rdb_last_save_time": datetime.fromtimestamp(int(persistence.get("rdb_last_save_time", 0)))
                .strftime("%Y-%m-%d %H:%M:%S") if persistence.get("rdb_last_save_time") else None,
                "aof_enabled": persistence.get("aof_enabled")}
    except Exception:  # noqa: BLE001
        return {}


def drop_caches():
    try:
        rb.run_on_server("sync\necho 3 | sudo -n tee /proc/sys/vm/drop_caches >/dev/null\n", timeout=120)
        rb.log("   board file cache emptied")
        return True
    except Exception as e:  # noqa: BLE001
        rb.log("   [WARN] could not empty the file cache (needs passwordless sudo for tee). Run it yourself on "
               "the server first: sync; echo 3 | sudo tee /proc/sys/vm/drop_caches")
        rb.log(f"   ({str(e).splitlines()[0]})")
        return False


def append_csv(rows):
    existing, fields = [], []
    if os.path.exists(OUTPUT_CSV):
        with open(OUTPUT_CSV, newline="") as f:
            reader = csv.DictReader(f)
            fields = list(reader.fieldnames or [])
            existing = list(reader)
    for row in rows:
        for key in row:
            if key not in fields:
                fields.append(key)
    tmp = OUTPUT_CSV + ".tmp"
    with open(tmp, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields, restval="", extrasaction="ignore")
        writer.writeheader()
        writer.writerows(existing + rows)
    os.replace(tmp, OUTPUT_CSV)


def main():
    p = argparse.ArgumentParser(description="RAM of Redis vector indexes already loaded (see the top of this file).")
    p.add_argument("indexes", nargs="*", help="indexes to measure (default: all)")
    p.add_argument("--restart", action="store_true",
                   help="docker restart redis first, wait until the snapshot is reloaded, indexed and settled")
    p.add_argument("--drop-caches", action="store_true", help="with --restart: empty the board's file cache too")
    args = p.parse_args()
    sys.stdout.reconfigure(line_buffering=True)

    rb.log(f"Redis at {rb.REDIS_HOST}:{rb.REDIS_PORT} (password {'from REDIS_PASSWORD' if rb.REDIS_PASSWORD else 'none'}), "
           f"container {rb.DB_CONTAINER}, data {rb.REDIS_DATA_DIR}")
    measured, emptied, restart_s = "as found, no restart", False, None
    if args.restart:
        persistence = rb.persistence_settings() or {}
        if not persistence.get("save") and persistence.get("appendonly") != "yes":
            sys.exit("Redis has no persistence (save \"\", appendonly no): a restart would lose all data. Not restarting.")
        rb.log(f"Restarting: docker restart -t 600 {rb.DB_CONTAINER} (Redis saves a snapshot first)")
        start = time.time()
        rb.run_on_server(f"docker restart -t 600 {rb.DB_CONTAINER} 2>&1\n", timeout=900)
        if args.drop_caches:
            emptied = drop_caches()
        rb.wait_for_redis()
    else:
        ready, note = rb.redis_ready()
        if not ready:
            sys.exit(f"Redis is not ready at {rb.REDIS_HOST}:{rb.REDIS_PORT}: {note}")

    all_indexes = rb.list_indexes()
    if all_indexes is None:
        sys.exit("Could not list Redis's indexes (is REDIS_PASSWORD set, and the redis package installed?)")
    names = args.indexes or all_indexes
    missing = [n for n in names if n not in all_indexes]
    if missing:
        sys.exit(f"Not in Redis: {', '.join(missing)} (indexes: {', '.join(all_indexes) or 'none'})")
    if not names:
        sys.exit("Nothing to measure: Redis has no indexes")
    if len(all_indexes) > 1:
        rb.log(f"[NOTE] Redis has {len(all_indexes)} indexes ({', '.join(all_indexes)}) and keeps all of them and their "
               "documents in memory, so the process and Redis-wide figures cover all of them together.")

    if args.restart:
        for name in all_indexes:            # every index (and its documents) affects the process RAM
            rb.COLLECTION_NAME = name
            rb.wait_until_indexed()
        restart_s = round(time.time() - start)
        rb.log(f"Restart, snapshot reload and re-indexing took {restart_s}s; waiting for Redis's RAM to settle")
        rb.wait_for_ram_to_settle()
        measured = "after restart (snapshot reloaded, re-indexed), before any search" + \
                   (", file cache emptied" if emptied else "")

    per_index = []
    for name in names:
        rb.COLLECTION_NAME = name
        docs, pct, indexing, vector_mb, total_mb, _ = rb.index_status()
        vtype, dim, algorithm, distance = vector_field(name)
        per_index.append({
            "index": name, "documents": docs, "percent_indexed": pct, "indexing": indexing,
            "vector_type": vtype, "dim": dim, "algorithm": algorithm, "distance": distance,
            "vector_index_mb": vector_mb, "collection_ram_gib": None if vector_mb is None else round(vector_mb / 1024, 3),
            "total_index_mb": total_mb, "restart_reload_s": restart_s,
        })
    dir_h, dir_gib, dir_path = rb.data_dir_size()
    redis_mem = rb.redis_memory()
    extra = redis_extra()
    ram = rb.measure_ram()
    measured_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    print(f"\n{'index':<28}{'documents':>12}{'indexed':>9}{'type':>10}{'dim':>6}{'algo':>6}{'vector idx GiB':>16}"
          f"{'total idx MB':>14}")
    for c in per_index:
        docs = f"{c['documents']:,}" if isinstance(c["documents"], int) else "?"
        pct = "?" if c["percent_indexed"] is None else f"{c['percent_indexed'] * 100:.0f}%"
        print(f"{c['index']:<28}{docs:>12}{pct:>9}{str(c['vector_type']):>10}{str(c['dim']):>6}{str(c['algorithm']):>6}"
              f"{str(c['collection_ram_gib']):>16}{str(c['total_index_mb']):>14}")
    print(f"keys in Redis: {extra.get('keys')} | last snapshot: {extra.get('rdb_last_save_time')} "
          f"({extra.get('rdb_last_bgsave_status')}), AOF {'on' if str(extra.get('aof_enabled')) == '1' else 'off'}")
    print(f"data dir (persistence files): {dir_h} ({dir_gib} GiB), {dir_path}")
    print("\n" + rb.describe_redis_memory(redis_mem))
    print(rb.describe_ram(ram))
    print("\nFor the summary table (" + measured + "):")
    print("  Collection RAM (GiB):                 " + ", ".join(f"{c['index']} {c['collection_ram_gib']}" for c in per_index)
          + "   (FT.INFO vector_index_sz_mb)")
    print(f"  Redis used_memory / peak (GiB):       {rb.gib((redis_mem or {}).get('used_memory'))} / "
          f"{rb.gib((redis_mem or {}).get('used_memory_peak'))}   (all data: documents + indexes)")
    print(f"  Process RES / private / shared (GiB): {rb.ram_value(ram, 'node', 'res')} / "
          f"{rb.ram_value(ram, 'node', 'private')} / {rb.ram_value(ram, 'node', 'shared')}")
    print(f"  Process swap / private + swap (GiB):  {rb.ram_value(ram, 'node', 'swap')} / "
          f"{rb.ram_value(ram, 'node', 'private_plus_swap')}   (VmSwap is not counted in RES)")
    print(f"  Board used / available (GiB):         {rb.ram_value(ram, None, 'sys_used')} / "
          f"{rb.ram_value(ram, None, 'sys_available')}   (swap used {rb.ram_value(ram, None, 'sys_swap_used')})")

    rows = [{"measured_at": measured_at, "measured": measured, **c, "indexes_in_redis": len(all_indexes),
             **extra, "data_dir_size": dir_h, "data_dir_gib": dir_gib, "data_dir_path": dir_path,
             **rb.redis_memory_columns("now", redis_mem), **rb.ram_columns("now", ram)} for c in per_index]
    append_csv(rows)
    print(f"\nSaved to {OUTPUT_CSV}")


if __name__ == "__main__":
    main()