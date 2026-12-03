#!/usr/bin/env bash
# THE settings file of publication_runs. Every test reads it; nothing else needs editing.
#   1. copy config.local.example.sh to config.local.sh and fill in YOUR values (config.local.sh is never committed)
#   2. run a test, e.g. ./1_dense_data_types_1m/run.sh qdrant
# Any value below can also be given on the command line:  DB_HOST=10.0.1.23 ./run.sh ...
_PUB="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
[ -f "$_PUB/config.local.sh" ] && source "$_PUB/config.local.sh"

# ---------------------------------------------------------------- the two machines
export DB_HOST="${DB_HOST:-}"                          # private IP of the DATABASE server (the machine the databases run on)
export SSH_USER="${SSH_USER:-admin}"                   # login user on the database server (key-based ssh from this client)
export SSH_TARGET="${SSH_TARGET:-$SSH_USER@$DB_HOST}"
export DB_HOME="${DB_HOME:-/home/$SSH_USER}"           # that user's home directory on the database server
export DB_BUILDS="${DB_BUILDS:-$DB_HOME/db-builds}"    # the DB_SETUP folder, copied to the database server (db.sh lives there)
export NDD_DIR="${NDD_DIR:-$DB_HOME/ndd}"              # Endee: checkout with build/ndd, on the database server

# ---------------------------------------------------------------- test credentials (must match the database server)
export REDIS_PASSWORD="${REDIS_PASSWORD:-}"            # same as REDIS_PASSWORD in db.env on the database server
export ENDEE_ROOT_TOKEN="${ENDEE_ROOT_TOKEN:-}"        # the token ndd is started with (NDD_ROOT_TOKEN)
export ENDEE_TOKEN="${ENDEE_TOKEN:-root/bench:$ENDEE_ROOT_TOKEN}"   # what the benchmark client sends: root/<database>:<root token>

# ---------------------------------------------------------------- AWS (only the tests that restore the 10M collections or change the machine size)
export AWS_REGION="${AWS_REGION:-us-east-1}"
export AWS_AZ="${AWS_AZ:-us-east-1a}"
export DB_INSTANCE_ID="${DB_INSTANCE_ID:-}"            # EC2 instance id of the database server
export CLIENT_INSTANCE_ID="${CLIENT_INSTANCE_ID:-}"    # EC2 instance id of this client
export S3_BUCKET="${S3_BUCKET:-}"                      # bucket holding the 10M collection backups
export S3_BACKUP="${S3_BACKUP:-s3://$S3_BUCKET/Other_DB_Backups/dense_10m_filter}"
export STOP_INSTANCES="${STOP_INSTANCES:-0}"           # 1 = stop BOTH instances when a long test ends. Default 0: nothing is ever stopped.

# ---------------------------------------------------------------- paths on this client
export PUB_DIR="$_PUB"
export ENGINE_DIR="$PUB_DIR/engine"
export REPO_DIR="$(cd "$PUB_DIR/.." && pwd)"           # this VectorDBBench checkout
export RESULTS_DIR="${RESULTS_DIR:-$PUB_DIR/results}"  # everything the tests write
export RUNS_DIR="${RUNS_DIR:-$RESULTS_DIR/runs}"
export DATASET_DIR="${DATASET_DIR:-$HOME/vectordataset}"        # Cohere 1M / 10M (VectorDBBench layout)
export DATASET_LOCAL_DIR="${DATASET_LOCAL_DIR:-$DATASET_DIR}"
export HYBRID_DIR="${HYBRID_DIR:-$HOME/hybrid_benchmarking}"    # the hybrid benchmark checkout
export HYBRID_DATA_DIR="${HYBRID_DATA_DIR:-$HOME/data}"         # BEIR Quora / MS MARCO files for the hybrid tests
export PY="${PY:-$REPO_DIR/venv/bin/python}"
export VDBB="${VDBB:-$REPO_DIR/venv/bin/vectordbbench}"
export XPY="${XPY:-$HYBRID_DIR/index-env/bin/python}"

# ---------------------------------------------------------------- earlier runs that later tests read (defaults = the recorded runs)
# tests 2, 4 and 6 replay the exact load commands of the filter runs, so they need those run folders in $RUNS_DIR.
# After running test 3 yourself, point these at your own run folders:  FILTER_1M_RUN=filter_1m_<date> ...
export FILTER_1M_RUN="${FILTER_1M_RUN:-filter_1m}"
export FILTER_10M_RUN="${FILTER_10M_RUN:-filter_10m}"
export DENSE_1M_MILVUS_RUN="${DENSE_1M_MILVUS_RUN:-dense_1m}"
export QUORA_RUNS="${QUORA_RUNS:-$RESULTS_DIR/hybrid_quora}"

# the benchmark client reads its dataset folder from this variable
export PYTHONUNBUFFERED=1

# call this at the start of a test: stops with a clear message if a required setting is empty
require_settings() {
  local miss=() v
  for v in "$@"; do [ -n "${!v:-}" ] || miss+=("$v"); done
  [ ${#miss[@]} -eq 0 ] || { echo "Missing settings: ${miss[*]}  -> set them in $PUB_DIR/config.local.sh" >&2; return 1; }
}
