#!/usr/bin/env python3
"""Remove ONLY the benchmark-owned collection/index of one DB (never flushes or wipes a whole server).

usage: reset_db.py --db {qdrant,redis,vespa,milvus,endee} [--collection NAME]
"""
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.normpath(_os.path.join(_os.path.dirname(_os.path.abspath(__file__)), ".")))
import cfg  # noqa: E402  (settings from config.sh)
import argparse
import os
import subprocess
import sys

HOST = cfg.DB_HOST
SSH = cfg.SSH_TARGET
DEFAULT_COLLECTION = {"qdrant": "QdrantLocalCollection", "milvus": "VDBBench", "vespa": "VectorDBBenchCollection"}


def reset_qdrant(name):
    from qdrant_client import QdrantClient

    c = QdrantClient(url=f"http://{HOST}:6333")
    c.delete_collection(name)
    print(f"qdrant: deleted collection {name}")


def reset_redis(name):
    import redis

    name = name or "index"
    r = redis.Redis(host=HOST, port=6379, password=cfg.REDIS_PASSWORD)
    try:
        # Drops ONLY this benchmark index and the documents it indexed (DD). Nothing else in the instance is touched.
        r.ft(name).dropindex(delete_documents=True)
        print(f"redis: dropped search index {name!r} together with its indexed documents; dbsize =", r.dbsize())
    except Exception as e:  # index may not exist yet
        print(f"redis: nothing to drop for {name!r} ({str(e)[:60]}); dbsize = {r.dbsize()}")


def reset_milvus(name):
    from pymilvus import MilvusClient

    c = MilvusClient(uri=f"http://{HOST}:19530", timeout=60)
    if c.has_collection(name):
        c.drop_collection(name)
    print(f"milvus: dropped collection {name}")


def reset_vespa(name):
    # Deletes the documents of ONE benchmark schema (document type) in the benchmark content cluster; the (now empty)
    # schema stays in the application. Without a name nothing is deleted: re-runs overwrite documents by id.
    if not name or name == "VectorDBBenchCollection" and not os.environ.get("VESPA_DELETE_DEFAULT"):
        print("vespa: no cleanup needed (schema is redeployed and documents are overwritten by id)")
        return
    from vespa.application import Vespa

    app = Vespa(url=f"http://{HOST}", port=int(os.environ.get("VESPA_PORT", "8080")))
    app.delete_all_docs(content_cluster_name="vectordbbench_content", schema=name)
    print(f"vespa: deleted all documents of schema {name!r}")


def reset_endee(name):
    import endee

    nd = endee.Endee(token=cfg.ENDEE_TOKEN)
    nd.set_base_url(f"http://{HOST}:{os.environ.get('ENDEE_PORT', '8080')}/api/v2")
    try:
        nd.delete_collection(name)
        print(f"endee: deleted collection {name}")
    except Exception as e:  # collection may not exist yet
        print(f"endee: nothing to delete ({str(e)[:80]})")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--collection")
    a = ap.parse_args()
    fn = {"qdrant": reset_qdrant, "redis": reset_redis, "vespa": reset_vespa, "milvus": reset_milvus, "endee": reset_endee}[a.db]
    fn(a.collection or DEFAULT_COLLECTION.get(a.db))
