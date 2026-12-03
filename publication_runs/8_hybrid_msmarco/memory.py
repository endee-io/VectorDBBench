#!/usr/bin/env python3
"""Measure RAM and disk used by ONE collection of one DB, plus the whole container for reference.

usage: memory.py --db DB --phase {baseline,loaded} --out FILE [--collection NAME]

Per-collection numbers come from the DB's own accounting where it has one; container cgroup memory
(anon = heap, file = page cache incl. mmap'd files) is recorded for every phase so a baseline -> loaded
delta can be computed. Run it with the collection loaded and warm (after the benchmark finished).
"""
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.normpath(_os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "../engine")))
import cfg  # noqa: E402  (settings from config.sh)
import argparse
import json
import os
import re
import subprocess
import time

HOST = cfg.DB_HOST
SSH = cfg.SSH_TARGET
CONTAINERS = {
    "qdrant": ["qdrant"],
    "redis": ["redis"],
    "vespa": [os.environ.get("VESPA_CONTAINER", "vespa")],
    "milvus": ["milvus-standalone", "milvus-minio", "milvus-etcd"],
    "endee": [],
}
DEFAULT_COLLECTION = {"qdrant": "QdrantLocalCollection", "milvus": "VDBBench", "vespa": "VectorDBBenchCollection"}
ENDEE_DATA_DIR = os.environ.get("ENDEE_DATA_DIR", f"{cfg.NDD_DIR}/data")


def ssh(cmd, check=False):
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", SSH, cmd], capture_output=True, text=True, timeout=300, stdin=subprocess.DEVNULL)
    return r.stdout.strip()


def cgroup(container):
    out = ssh(
        f'id=$(docker inspect -f "{{{{.Id}}}}" {container}); '
        f'f=/sys/fs/cgroup/system.slice/docker-$id.scope; '
        f'echo current $(cat $f/memory.current); grep -E "^(anon|file|file_mapped|shmem) " $f/memory.stat'
    )
    d = {}
    for line in out.splitlines():
        k, v = line.split()
        d[k] = int(v)
    return d


def du_alloc(path):
    """allocated size (blocks really used on disk), next to du()'s apparent size (: sparse / pre-allocated files)"""
    out = ssh(f"sudo -n sh -c 'du -s --block-size=1 {path}' 2>/dev/null | awk '{{s+=$1}} END {{if (NR) print s}}'")   # : wildcards expanded as root
    m = re.match(r"(\d+)", out)
    return int(m.group(1)) if m else None


def du(path):
    out = ssh(f"sudo -n sh -c 'du -sb {path}' 2>/dev/null | awk '{{s+=$1}} END {{if (NR) print s}}'")   # : wildcards expanded as root
    m = re.match(r"(\d+)", out)
    return int(m.group(1)) if m else None


def native_qdrant(name):
    import requests

    t = requests.get(f"http://{HOST}:6333/telemetry?details_level=6", timeout=60).json()["result"]
    ram = disk = vec = pts = 0
    for c in t["collections"]["collections"]:
        if c["id"] != name:
            continue
        for sh in c["shards"]:
            loc = sh.get("local") or {}
            for seg in loc.get("segments", []):
                i = seg["info"]
                ram += i.get("ram_usage_bytes", 0)
                disk += i.get("disk_usage_bytes", 0)
                vec += i.get("vectors_size_bytes", 0)
                pts += i.get("num_points", 0)
    info = requests.get(f"http://{HOST}:6333/collections/{name}", timeout=60).json()["result"]
    # NOTE: Qdrant 1.20 reports ram_usage_bytes/disk_usage_bytes as 0 in telemetry, so those are only kept when
    # non-zero; RAM for Qdrant is taken from the container cgroup delta (see summarize.py), disk from the
    # collection directory size.
    return {
        "native_ram_bytes": ram or None,
        "native_disk_bytes": (disk or None) if disk else None,
        "native_vectors_bytes": vec,
        "points": pts,
        "indexed_vectors": info.get("indexed_vectors_count"),
        "segments": info.get("segments_count"),
        "dir_bytes": du(f"{cfg.DB_BUILDS}/qdrant/volumes/qdrant/collections/{name}"),
        "dir_alloc_bytes": du_alloc(f"{cfg.DB_BUILDS}/qdrant/volumes/qdrant/collections/{name}"),
    }


def native_redis(name):
    import redis

    r = redis.Redis(host=HOST, port=6379, password=cfg.REDIS_PASSWORD)
    mem = r.info("memory")
    out = {"used_memory_bytes": mem["used_memory"], "dbsize": r.dbsize()}
    try:
        info = r.ft(name or "index").info()
        mb = lambda k: float(info.get(k, 0)) * 1024 * 1024
        out.update(
            native_ram_bytes=mem["used_memory"],  # whole instance == this collection (server is reset per run): docs + index
            index_only_bytes=mb("total_index_memory_sz_mb"),
            vector_index_bytes=mb("vector_index_sz_mb"),
            doc_table_bytes=mb("doc_table_size_mb"),
            inverted_bytes=mb("inverted_sz_mb"),
            num_docs=info.get("num_docs"),
            indexing=info.get("indexing"),
        )
    except Exception as e:
        out["ft_info_error"] = str(e)[:100]
    # persisted size: force an RDB snapshot (the only on-disk form Redis has)
    try:
        r.bgsave()
        for _ in range(3600):   # : was 120 s, too short for a 10M dump
            if r.info("persistence")["rdb_bgsave_in_progress"] == 0:
                break
            time.sleep(1)
        out["native_disk_bytes"] = du(f"{cfg.DB_BUILDS}/redis/volumes/redis/dump.rdb")
        out["native_disk_alloc_bytes"] = du_alloc(f"{cfg.DB_BUILDS}/redis/volumes/redis/dump.rdb")
    except Exception as e:
        out["rdb_error"] = str(e)[:100]
    return out


def native_milvus(name):
    from pymilvus import MilvusClient, connections, utility

    c = MilvusClient(uri=f"http://{HOST}:19530", timeout=60)
    cid = c.describe_collection(name).get("collection_id")
    connections.connect(alias="fp", uri=f"http://{HOST}:19530")
    segs = utility.get_query_segment_info(name, using="fp")
    mem = sum(s.mem_size for s in segs)
    rows = sum(s.num_rows for s in segs)
    out = {
        "native_ram_bytes": mem,
        "loaded_segments": len(segs),
        "loaded_rows": rows,
        "collection_id": cid,
        "index_names": sorted({s.index_name for s in segs}),
    }
    # storage: object-store files that belong to this collection id (insert/stats/delta logs + index files)
    # storage (fixed ). The old value (kept as native_disk_raw_dir_bytes) summed every file under the
    # collection id: it also counted segments that compaction had already dropped (kept on disk until Milvus' garbage
    # collection, default 3 h) and it missed the index files, which live under index_files/<build>/<ver>/<partition>/
    # <segment>, not under the collection id. native_disk_bytes = files of the LIVE segments only (Milvus'
    # list_persistent_segments): insert/stats/delta logs + their index files. etcd and the WAL (rdb_data) are shared.
    B = f"{cfg.DB_BUILDS}/milvus/volumes/minio/a-bucket/files"
    out["native_disk_raw_dir_bytes"] = du(f"$(ls -d {B}/*/*/{cid} {B}/*/{cid} 2>/dev/null | tr '\\n' ' ')")
    try:
        live = [str(s.segment_id) for s in c.list_persistent_segments(name)]
        segre = "|".join(live) or "none"
        sizes = ssh(
            f"B={B}; cid={cid}; "
            f"a=$(sudo -n find $B/insert_log/$cid $B/stats_log/$cid $B/delta_log/$cid -mindepth 2 -maxdepth 2 -type d 2>/dev/null"
            f" | grep -E '/({segre})$' | xargs -r sudo -n du -sb | awk '{{s+=$1}} END {{print s+0}}'); "
            f"b=$(sudo -n find $B/index_files -mindepth 4 -maxdepth 4 -type d 2>/dev/null"
            f" | grep -E '/({segre})$' | xargs -r sudo -n du -sb | awk '{{s+=$1}} END {{print s+0}}'); echo $a $b").split()
        out["native_disk_binlog_bytes"], out["native_disk_index_bytes"] = int(sizes[0]), int(sizes[1])
        out["native_disk_bytes"] = int(sizes[0]) + int(sizes[1])
        alloc = ssh(
            f"B={B}; cid={cid}; "
            f"a=$(sudo -n find $B/insert_log/$cid $B/stats_log/$cid $B/delta_log/$cid -mindepth 2 -maxdepth 2 -type d 2>/dev/null"
            f" | grep -E '/({segre})$' | xargs -r sudo -n du -s --block-size=1 | awk '{{s+=$1}} END {{print s+0}}'); "
            f"b=$(sudo -n find $B/index_files -mindepth 4 -maxdepth 4 -type d 2>/dev/null"
            f" | grep -E '/({segre})$' | xargs -r sudo -n du -s --block-size=1 | awk '{{s+=$1}} END {{print s+0}}'); echo $a $b").split()
        out["native_disk_alloc_bytes"] = int(alloc[0]) + int(alloc[1])
        out["persistent_segments"] = len(live)
    except Exception as e:
        out["native_disk_bytes"] = None
        out["native_disk_error"] = str(e)[:200]
    # raw query-node metrics, kept for inspection (Milvus 3.0.x does not fill in mem_size per segment)
    try:
        import requests

        txt = requests.get(f"http://{HOST}:9091/metrics", timeout=30).text
        out["querynode_metrics"] = [
            l for l in txt.splitlines()
            if l.startswith("milvus_querynode_") and "_bucket" not in l and re.search(r"size|mem|bytes|entity", l)
        ][:60]
    except Exception as e:
        out["querynode_metrics_error"] = str(e)[:80]
    out["native_ram_bytes"] = out["native_ram_bytes"] or None
    return out


def native_vespa(name):
    time.sleep(70)  # proton publishes its metric snapshot every ~60s
    txt = ssh(f'docker exec {os.environ.get("VESPA_CONTAINER", "vespa")} curl -s localhost:19092/prometheus/v1/values')
    out = {"native_ram_bytes": 0, "native_disk_bytes": 0, "docs": None}
    for line in txt.splitlines():
        if line.startswith("#") or "documenttype=" not in line:
            continue
        m = re.match(r'(\w+)\{.*documenttype="([^"]+)".*\}\s+([0-9.eE+-]+)', line)
        if not m or m.group(2).lower() != name.lower():
            continue
        metric, val = m.group(1), float(m.group(3))
        if metric == "content_proton_documentdb_memory_usage_allocated_bytes_last":
            out["native_ram_bytes"] = val
        elif metric == "content_proton_documentdb_disk_usage_last":
            out["native_disk_bytes"] = val
        elif metric == "content_proton_documentdb_documents_total_last":
            out["docs"] = val
    # : Vespa's disk metric counts only the document store; also measure the folders on disk
    V = "/var/lib/docker/volumes/*vespa-var/_data/db/vespa/search/cluster.*/n0"   # any compose project name
    out["docdb_dir_bytes"], out["docdb_dir_alloc_bytes"] = du(f"{V}/documents/{name}"), du_alloc(f"{V}/documents/{name}")
    out["tls_bytes"], out["tls_alloc_bytes"] = du(f"{V}/tls"), du_alloc(f"{V}/tls")
    return out


def native_endee(name):
    # ndd runs as a plain process (no container): RAM = its resident memory. VmRSS = RssAnon (heap) + RssFile (memory-mapped
    # data files, i.e. MDBX pages of the collections in RAM). The benchmark restarts ndd before each config, so the growth from
    # the baseline to after the load belongs to this collection only.
    pid = ssh("pgrep -f '^./build/ndd' | head -1")
    st = {}
    if pid:
        for line in ssh(f"grep -E '^(VmRSS|RssAnon|RssFile|RssShmem):' /proc/{pid}/status").splitlines():
            k, v = line.split(":")[0], line.split()[1]
            st[k] = int(v) * 1024
    coll_dir = ""
    if name:  # exact folder name first, then any folder containing the name
        coll_dir = ssh(f"find {ENDEE_DATA_DIR} -mindepth 1 -maxdepth 3 -type d -name '{name}' 2>/dev/null | head -1") or \
                   ssh(f"find {ENDEE_DATA_DIR} -mindepth 1 -maxdepth 3 -type d -iname '*{name}*' 2>/dev/null | head -1")
    api = {}
    if name:  # Endee's own per-collection accounting: GET /api/v2/collection/<name>/memory (cross-check)
        try:
            import requests

            r = requests.get(f"http://{HOST}:{os.environ.get('ENDEE_PORT', '8080')}/api/v2/collection/{name}/memory",
                             headers={"Authorization": cfg.ENDEE_TOKEN}, timeout=30)
            api = r.json() if r.status_code == 200 else {"status": r.status_code}
        except Exception as e:
            api = {"error": str(e)[:100]}
    return {
        "endee_memory_api": api,
        "pid": pid,
        "process_rss_bytes": st.get("VmRSS"),
        "rss_anon_bytes": st.get("RssAnon"),
        "rss_file_bytes": st.get("RssFile"),
        "collection_dir": coll_dir or None,
        "native_disk_bytes": du(coll_dir) if coll_dir else None,
        "native_disk_alloc_bytes": du_alloc(coll_dir) if coll_dir else None,
        "data_dir_bytes": du(ENDEE_DATA_DIR),
    }


NATIVE = {"qdrant": native_qdrant, "redis": native_redis, "milvus": native_milvus, "vespa": native_vespa, "endee": native_endee}

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--phase", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--collection")
    a = ap.parse_args()
    name = a.collection or DEFAULT_COLLECTION.get(a.db)
    res = {"db": a.db, "phase": a.phase, "collection": name, "ts": time.time(), "cgroup": {c: cgroup(c) for c in CONTAINERS[a.db]}}
    if a.phase == "loaded":
        try:
            res["native"] = NATIVE[a.db](name)
        except Exception as e:
            res["native_error"] = repr(e)[:300]
    elif a.db == "endee":
        res["native"] = native_endee(name)
    json.dump(res, open(a.out, "w"), indent=1)
    print(json.dumps(res)[:400])
