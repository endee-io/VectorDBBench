#!/usr/bin/env python3
"""
Measures the RAM Milvus uses for collections that are already loaded into it (no insert, no benchmark run):
the Milvus equivalent of measure_collection_ram.py (Endee), measure_qdrant_ram.py and measure_vespa_ram.py.

  python measure_milvus_ram.py                                  every LOADED collection, as found (no restart)
  python measure_milvus_ram.py VectorDBBench768D1MBf16          only this collection (loaded first if it is not)
  python measure_milvus_ram.py --restart VectorDBBench768D1MBf16
        docker restart milvus-standalone, wait until Milvus is up, load the collection if Milvus has not reloaded
        it by itself, wait until the RAM has settled, then measure ("after restart + load, before any search":
        the same idea as Endee's restart + object fetch)
  python measure_milvus_ram.py --restart --release-others VectorDBBench768D1MBf16
        also release every other loaded collection first, so the process figures are for this one alone
  python measure_milvus_ram.py --restart --drop-caches VectorDBBench768D1MBf16
        also empty the board's file cache after the restart

Milvus only keeps a collection in memory while it is LOADED, and keeps every loaded collection there. So the
milvus-process figures cover all loaded collections together: for per-collection numbers, have only the
measured collection loaded (--release-others does that; releasing keeps the data, it only frees the memory).

Per collection (from Milvus): rows, load state, vector field type and dimension, index type / state / indexed
rows, and how long a load took if the script loaded it. Milvus has no simple per-collection memory API, so there
is no "collection RAM" figure; data dir = du of the whole Milvus data folder (all collections, etcd and MinIO).
Whole Milvus (from /proc of the processes of the three containers, the same as the benchmark script):
  milvus process   RES, private (RES - SHR), shared / file-backed, swap (VmSwap, not part of RES) and
                   private + swap (the memory that cannot be dropped)
  all containers   milvus + etcd + minio together, and each container's RES
Board (free): used (= total - available), available, buff/cache, swap used.

Uses the settings and code of run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot.py (same folder):
SERVER_SSH, MILVUS_HOST/PORT, MAIN_CONTAINER, MILVUS_CONTAINERS, MILVUS_VOLUMES_DIR. Results are added to
OUTPUT_CSV, one row per collection.
"""
import argparse
import csv
import os
import sys
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run_milvus_benchmark_with_ram_and_temp_with_sudo_reboot as mb  # noqa: E402

OUTPUT_CSV = os.path.join(HERE, "milvus_collection_ram_results.csv")


def describe_vector_field(name):
    """(vector type, dimension, collection id) from describe_collection; None where not reported."""
    def read(c):
        info = c.describe_collection(collection_name=name)
        for field in info.get("fields", []):
            ftype = str(field.get("type", ""))
            if "VECTOR" in ftype.upper():
                params = field.get("params") or {}
                return ftype.split(".")[-1], params.get("dim"), info.get("collection_id")
        return None, None, info.get("collection_id")
    return mb._with_client(read, default=(None, None, None))


def release(name):
    mb._with_client(lambda c: c.release_collection(collection_name=name))


def drop_caches():
    try:
        mb.run_on_server("sync\necho 3 | sudo -n tee /proc/sys/vm/drop_caches >/dev/null\n", timeout=120)
        mb.log("   board file cache emptied")
        return True
    except Exception as e:  # noqa: BLE001
        mb.log("   [WARN] could not empty the file cache (needs passwordless sudo for tee). Run it yourself on "
               "the server first: sync; echo 3 | sudo tee /proc/sys/vm/drop_caches")
        mb.log(f"   ({str(e).splitlines()[0]})")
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
    p = argparse.ArgumentParser(description="RAM of collections loaded in Milvus (see the top of this file).")
    p.add_argument("collections", nargs="*", help="collections to measure (default: every loaded collection)")
    p.add_argument("--restart", action="store_true",
                   help="docker restart the Milvus server first, wait until it is up, loaded and settled")
    p.add_argument("--release-others", action="store_true",
                   help="release every other loaded collection first (keeps their data, frees their memory)")
    p.add_argument("--drop-caches", action="store_true", help="with --restart: empty the board's file cache too")
    args = p.parse_args()
    sys.stdout.reconfigure(line_buffering=True)

    mb.log(f"Milvus at {mb.MILVUS_URI}, containers {', '.join(mb.MILVUS_CONTAINERS)}, data {mb.MILVUS_VOLUMES_DIR}")
    measured, emptied = "as found, no restart", False
    if args.restart:
        mb.log(f"Restarting: docker restart {mb.MAIN_CONTAINER}")
        mb.run_on_server(f"docker restart -t 120 {mb.MAIN_CONTAINER} 2>&1\n", timeout=600)
        if args.drop_caches:
            emptied = drop_caches()
        mb.wait_for_milvus()
    elif not mb.milvus_ready():
        sys.exit(f"Milvus is not up at http://{mb.MILVUS_HOST}:{mb.MILVUS_HEALTH_PORT}/healthz")

    all_collections = mb.list_collections()
    if all_collections is None:
        sys.exit(f"Could not list Milvus's collections at {mb.MILVUS_URI} (is pymilvus installed?)")
    missing = [n for n in args.collections if n not in all_collections]
    if missing:
        sys.exit(f"Not in Milvus: {', '.join(missing)} (collections: {', '.join(all_collections) or 'none'})")

    if args.release_others:
        for name in all_collections:
            if name not in args.collections and mb.load_state(name) == "Loaded":
                mb.log(f"Releasing {name} (its data is kept, only its memory is freed)")
                release(name)

    # the collections to measure: the named ones (loaded now if needed), otherwise every loaded one
    load_seconds = {}
    if args.collections:
        names = args.collections
        for name in names:
            mb.COLLECTION_NAME = name
            load_seconds[name] = mb.ensure_loaded()
    else:
        names = [n for n in all_collections if mb.load_state(n) == "Loaded"]
        if not names:
            sys.exit("No collection is loaded in Milvus: name the one to measure, and the script loads it")
    loaded_now = [n for n in all_collections if mb.load_state(n) == "Loaded"]
    if len(loaded_now) > len(names):
        mb.log(f"[NOTE] {len(loaded_now)} collections are loaded ({', '.join(loaded_now)}); the milvus-process and "
               "board figures cover all of them. Use --release-others for per-collection numbers.")

    if args.restart or any(load_seconds.values()):
        mb.log("Waiting for Milvus's RAM to settle")
        mb.wait_for_ram_to_settle()
    if args.restart:
        measured = "after restart + load, before any search" + (", file cache emptied" if emptied else "")
    elif any(load_seconds.values()):
        measured = "after load (no restart), before any search"

    per_collection = []
    for name in names:
        mb.COLLECTION_NAME = name
        rows, _ = mb.collection_rows()
        vtype, dim, coll_id = describe_vector_field(name)
        index = mb.index_progress() or (None, None, None, None)
        per_collection.append({
            "collection": name, "collection_id": coll_id, "rows": rows, "load_state": mb.load_state(name),
            "vector_type": vtype, "dim": dim, "index_type": index[3], "index_state": index[2],
            "indexed_rows": index[0], "load_into_memory_s": load_seconds.get(name),
        })
    dir_h, dir_gib, dir_path = mb.data_dir_size()
    ram = mb.measure_ram()
    measured_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    print(f"\n{'collection':<32}{'rows':>12}{'state':>9}{'vector type':>17}{'dim':>6}{'index':>8}{'indexed':>12}"
          f"{'load s':>8}")
    for c in per_collection:
        rows = f"{c['rows']:,}" if isinstance(c["rows"], int) else "?"
        indexed = f"{c['indexed_rows']:,}" if isinstance(c["indexed_rows"], int) else "?"
        load_s = "" if c["load_into_memory_s"] is None else str(c["load_into_memory_s"])
        print(f"{c['collection']:<32}{rows:>12}{str(c['load_state']):>9}{str(c['vector_type']):>17}"
              f"{str(c['dim']):>6}{str(c['index_type']):>8}{indexed:>12}{load_s:>8}")
    print(f"data dir (all Milvus data: collections, etcd, MinIO): {dir_h} ({dir_gib} GiB), {dir_path}")
    print("\n" + mb.describe_ram(ram))
    print("\nFor the summary table (" + measured + "):")
    print(f"  Process RES / private / shared (GiB): {mb.ram_value(ram, 'node', 'res')} / "
          f"{mb.ram_value(ram, 'node', 'private')} / {mb.ram_value(ram, 'node', 'shared')}")
    print(f"  Process swap / private + swap (GiB):  {mb.ram_value(ram, 'node', 'swap')} / "
          f"{mb.ram_value(ram, 'node', 'private_plus_swap')}   (VmSwap is not counted in RES)")
    per = " | ".join(f"{c.replace('milvus-', '')} {mb.container_value(ram, c, 'res')}" for c in mb.MILVUS_CONTAINERS)
    print(f"  All Milvus containers RES / private + swap (GiB): {mb.ram_value(ram, 'total', 'res')} / "
          f"{mb.ram_value(ram, 'total', 'private_plus_swap')}   ({per})")
    print(f"  Board used / available (GiB):         {mb.ram_value(ram, None, 'sys_used')} / "
          f"{mb.ram_value(ram, None, 'sys_available')}   (swap used {mb.ram_value(ram, None, 'sys_swap_used')})")
    print("  Collection RAM: n/a (Milvus has no simple per-collection memory API)")

    rows = [{"measured_at": measured_at, "measured": measured, **c, "collections_loaded": len(loaded_now),
             "data_dir_size": dir_h, "data_dir_gib": dir_gib, "data_dir_path": dir_path,
             **mb.ram_columns("now", ram)} for c in per_collection]
    append_csv(rows)
    print(f"\nSaved to {OUTPUT_CSV}")


if __name__ == "__main__":
    main()
    