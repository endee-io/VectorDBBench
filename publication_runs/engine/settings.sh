#!/usr/bin/env bash
# Settings for the 1M runs (Cohere 1M, 768-D, cosine). Every value can be overridden from the environment.
HERE_1M="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE_1M/../config.sh"                  # one settings file for everything
export PB_DIR="$HERE_1M"                       # reset_db.py / footprint.py live next to this file


export PY="${PY:-$REPO_DIR/venv/bin/python}"
export VDBB="${VDBB:-$REPO_DIR/venv/bin/vectordbbench}"
[ -n "${EXTRA_PYTHONPATH:-}" ] && export PYTHONPATH="$EXTRA_PYTHONPATH${PYTHONPATH:+:$PYTHONPATH}"

export DATASET_LOCAL_DIR="${DATASET_LOCAL_DIR:-${DATASET_DIR}}"
export CASE_TYPE="${CASE_TYPE:-Performance768D1M}"
export K="${K:-30}"
export NUM_CONCURRENCY="${NUM_CONCURRENCY:-16}"
export CONC_DURATION="${CONC_DURATION:-30}"
export CONC_TIMEOUT="${CONC_TIMEOUT:-3600}"
export NUM_PER_BATCH="${NUM_PER_BATCH:-1000}"
export M="${M:-16}"
export EF_CON="${EF_CON:-128}"
export EF_SEARCH="${EF_SEARCH:-128}"
# Cohere 1M is NOT unit-normalised: largest |component| = 5.5046
#   (python -m vectordb_bench.tools.int8_scale $DATASET_LOCAL_DIR/cohere/cohere_medium_1m/shuffle_train.parquet)
export INT8_MAX_ABS="${INT8_MAX_ABS:-5.5046}"

export VESPA_CONTAINER="${VESPA_CONTAINER:-vespa}"     # container name created by ~/db-builds/db.sh
export RUN_ID="${RUN_ID:-dense_1m}"
export OUT_DIR="${OUT_DIR:-$RUNS_DIR/$RUN_ID}"
