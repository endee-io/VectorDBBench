#!/usr/bin/env bash
# Downloads the benchmark datasets to $DATASET_DIR with the downloader of this repository.
#   ./3_datasets.sh 1M      Cohere 1M (needed by every 1M test)
#   ./3_datasets.sh 10M     Cohere 10M (about 45 GB; needed by the 10M tests)
# The hybrid tests read BEIR Quora / MS MARCO from $HYBRID_DATA_DIR, see the hybrid_benchmarking README.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../config.sh"
size="${1:?usage: ./3_datasets.sh <1M|10M>}"
tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
sed "s|^DATASET_SIZE = .*|DATASET_SIZE = \"$size\"|; s|^ROOT_DIR = .*|ROOT_DIR = \"$DATASET_DIR\"|" "$REPO_DIR/DOWNLOAD_DATASET.py" > "$tmp/download.py"
"$PY" -m pip install -q requests tqdm
"$PY" "$tmp/download.py"
echo "downloaded to $DATASET_DIR. The 10M label / number-range filter files (scalar_labels, neighbors_labels_*, neighbors_int_*) must be in cohere_large_10m too: ./check.sh lists what is missing."
