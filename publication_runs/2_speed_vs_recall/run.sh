#!/usr/bin/env bash
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../config.sh"
require_settings DB_HOST SSH_TARGET REDIS_PASSWORD ENDEE_ROOT_TOKEN DB_INSTANCE_ID CLIENT_INSTANCE_ID S3_BUCKET
# 10M then 1M, six DB setups, eight search depths, six runs each. Changes the instance type of the DB server (r7i.2xlarge for 10M,
# c7i.2xlarge for 1M) and puts it back at the end.
#   SCALES=1m ./run.sh              only one scale        DRY_RUN=1 ./run.sh    walk through the plan, change nothing
#   RESUME=run_<date_time> ./run.sh continue an interrupted run (finished runs are skipped)
exec "$HERE/speed_vs_recall.sh" "$@"
