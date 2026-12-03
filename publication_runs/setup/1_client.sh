#!/usr/bin/env bash
# One-time setup of the CLIENT machine (the one that drives the benchmarks): Python environments for both benchmark tools.
# Idempotent: run it again after a failure.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../config.sh"
sudo apt-get install -y git curl jq python3-venv python3-dev build-essential awscli tmux >/dev/null 2>&1 || echo "(apt step skipped - install git, curl, jq, python3-venv, awscli yourself if missing)"

echo "== 1/3  VectorDBBench (dense and filter tests): $REPO_DIR/venv"
[ -x "$PY" ] || python3 -m venv "$REPO_DIR/venv"
"$PY" -m pip install -q --upgrade pip
"$PY" -m pip install -q -e "$REPO_DIR[qdrant,redis,vespa,endee]"
"$PY" -c "import vectordb_bench, qdrant_client, redis, vespa, endee, pymilvus; print('  ok: client libraries import')"

echo "== 2/3  Hybrid benchmark (hybrid tests): $HYBRID_DIR"
if [ ! -d "$HYBRID_DIR/.git" ]; then
  git clone --branch Endee_v2_precision_benchmark https://github.com/endee-io/hybrid_benchmarking "$HYBRID_DIR"
fi
[ -x "$XPY" ] || ( cd "$HYBRID_DIR" && bash setup.sh )
[ -x "$XPY" ] && echo "  ok: $XPY" || echo "  hybrid environment missing - run 'bash setup.sh' inside $HYBRID_DIR"

echo "== 3/3  folders"
mkdir -p "$RESULTS_DIR" "$RUNS_DIR" "$DATASET_DIR" "$HYBRID_DATA_DIR"
echo "done. Next: ./setup/2_database_server.sh   then   ./setup/3_datasets.sh   then   ./setup/check.sh"
