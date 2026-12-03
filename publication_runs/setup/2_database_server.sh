#!/usr/bin/env bash
# One-time setup of the DATABASE server, driven from the client over ssh: copies DB_SETUP to the server (db.sh + the compose files
# of Milvus, Qdrant, Redis and Vespa) and installs Docker. Endee (ndd) is a separate build, see the message at the end.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../config.sh"
require_settings DB_HOST SSH_TARGET REDIS_PASSWORD
SSH=(ssh -o BatchMode=yes -o ConnectTimeout=20 "$SSH_TARGET")
"${SSH[@]}" true || { echo "cannot ssh to $SSH_TARGET (key-based login needed)"; exit 1; }
"${SSH[@]}" "command -v docker >/dev/null || { curl -fsSL https://get.docker.com | sudo sh && sudo usermod -aG docker \$USER; }; sudo apt-get install -y curl jq zip python3 tmux awscli >/dev/null 2>&1; true"
tar -C "$REPO_DIR/DB_SETUP" -cf - . | "${SSH[@]}" "mkdir -p $DB_BUILDS && tar -C $DB_BUILDS -xf -"
# fill db.env: the server's private IP, the Redis password; MinIO keys keep their defaults
[[ "$REDIS_PASSWORD" =~ ^[A-Za-z0-9]+$ ]] || { echo "REDIS_PASSWORD must be letters and digits only (it is written into the Redis compose file)"; exit 1; }
"${SSH[@]}" "cd $DB_BUILDS && sed -i 's|^BIND_IP=.*|BIND_IP=$DB_HOST|; s|^REDIS_PASSWORD=.*|REDIS_PASSWORD=$REDIS_PASSWORD|' db.env && chmod +x db.sh"
# The tests change Redis settings (search timeout, snapshots) by editing this exact line of redis/docker-compose.yml and restoring it
# afterwards, so the password is written into the line the way the recorded runs had it. Redis then uses its default snapshot rules.
"${SSH[@]}" "cd $DB_BUILDS/redis && sed -i 's|^\([[:space:]]*command: \).*|\1[\"redis-server\", \"--requirepass\", \"$REDIS_PASSWORD\"]|' docker-compose.yml && grep -c 'command: \\[\"redis-server' docker-compose.yml >/dev/null && echo 'redis compose: command line set'"
"${SSH[@]}" "cd $DB_BUILDS && ./db.sh versions | head -8"
cat <<MSG

Database server ready: $DB_BUILDS (db.sh start|stop|wipe <milvus|qdrant|redis|vespa>).
Endee (ndd) is built separately: put a checkout with a built binary at $NDD_DIR (so that $NDD_DIR/build/ndd exists), then
  - the tests start it themselves inside a tmux session called 'ndd' with NDD_ROOT_TOKEN=\$ENDEE_ROOT_TOKEN.
Open ports 8080 (Endee, Vespa), 6379, 6333, 6334, 19530, 9091 on the server's security group ONLY to this client's private IP.
MSG
