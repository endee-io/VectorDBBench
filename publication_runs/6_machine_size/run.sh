#!/usr/bin/env bash
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../config.sh"
require_settings DB_HOST SSH_TARGET REDIS_PASSWORD ENDEE_ROOT_TOKEN DB_INSTANCE_ID CLIENT_INSTANCE_ID S3_BUCKET
# Does each DB's 10M collection run on a smaller machine, and how fast? Switches the DB server to c7i.2xlarge (16 GB) and m7i.2xlarge
# (32 GB), measures every DB on each, and puts it back on r7i.2xlarge (64 GB). Needs the S3 backups and AWS permissions to
# stop / start / modify the DB instance.
#   TIERS="c7i.2xlarge" ./run.sh     one tier only         DRY_RUN=1 ./run.sh   walk through the flow, change nothing
#   RESUME=<old run folder> ./run.sh continue an interrupted run
exec "$HERE/machine_size.sh" "$@"
