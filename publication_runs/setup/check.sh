#!/usr/bin/env bash
# Checks everything the tests need, changes nothing. Run it before the first test and after any change of machines.
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../config.sh"
bad=0; ok() { printf '  ok      %s\n' "$*"; }; no() { printf '  MISSING %s\n' "$*"; bad=1; }
echo "settings";   for v in DB_HOST SSH_TARGET REDIS_PASSWORD ENDEE_ROOT_TOKEN; do [ -n "${!v}" ] && ok "$v" || no "$v (config.local.sh)"; done
for v in DB_INSTANCE_ID CLIENT_INSTANCE_ID S3_BUCKET; do [ -n "${!v}" ] && ok "$v (tests 2, 5-10M, 6)" || echo "  not set $v (only tests 2, 5 at 10M, 6)"; done
echo "client";     for f in "$PY" "$VDBB" "$XPY"; do [ -x "$f" ] && ok "$f" || no "$f (setup/1_client.sh)"; done
for f in "$DATASET_DIR/cohere/cohere_medium_1m" "$DATASET_DIR/cohere/cohere_large_10m/test.parquet" "$DATASET_DIR/cohere/cohere_large_10m/neighbors.parquet" "$HYBRID_DATA_DIR/beir_quora"; do
  [ -e "$f" ] && ok "$f" || echo "  not found $f (only needed by the tests that use it)"; done
echo "database server"
if ssh -o BatchMode=yes -o ConnectTimeout=15 "$SSH_TARGET" true 2>/dev/null; then ok "ssh $SSH_TARGET"
  ssh -n "$SSH_TARGET" "test -x $DB_BUILDS/db.sh" && ok "$DB_BUILDS/db.sh" || no "$DB_BUILDS/db.sh (setup/2_database_server.sh)"
  ssh -n "$SSH_TARGET" "test -x $NDD_DIR/build/ndd" && ok "$NDD_DIR/build/ndd (Endee)" || no "$NDD_DIR/build/ndd (Endee binary)"
  ssh -n "$SSH_TARGET" "docker ps >/dev/null 2>&1" && ok "docker usable" || no "docker (user not in the docker group?)"
  echo "  free disk on the server: $(ssh -n "$SSH_TARGET" "df -BG --output=avail / | tail -1" | tr -d ' ')"
else no "ssh $SSH_TARGET"; fi
echo "aws";        aws sts get-caller-identity >/dev/null 2>&1 && ok "credentials" || echo "  not available (only tests 2, 5 at 10M, 6)"
[ $bad = 0 ] && echo "all required parts present" || { echo "something required is missing (see MISSING above)"; exit 1; }
