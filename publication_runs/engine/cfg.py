"""Settings for the Python scripts: every name comes from the environment, which config.sh fills.
Use as  import cfg; cfg.DB_HOST.  A missing setting stops with a clear message."""
import os


def __getattr__(name):
    try:
        return os.environ[name]
    except KeyError:
        raise AttributeError(f"setting {name} is not set - start the test through its run.sh (it reads config.sh), "
                             f"or run 'source config.sh' first") from None


def localize(text):
    """Make a recorded benchmark command usable on this setup: the placeholders of a recorded run folder
    (db-host, __REDIS_PASSWORD__, ...) become the values of config.sh."""
    for old, new in (("db-host", "DB_HOST"), ("__REDIS_PASSWORD__", "REDIS_PASSWORD"), ("__ENDEE_TOKEN__", "ENDEE_TOKEN"),
                     ("__ENDEE_ROOT_TOKEN__", "ENDEE_ROOT_TOKEN"), ("/home/bench/vectordataset", "DATASET_DIR"),
                     ("/home/admin/vectordataset", "DATASET_DIR"), ("/home/bench/VectorDBBench", "REPO_DIR")):
        text = text.replace(old, os.environ.get(new, old))
    return text
