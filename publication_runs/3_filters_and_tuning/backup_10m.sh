#!/usr/bin/env bash
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../config.sh"
require_settings DB_HOST SSH_TARGET REDIS_PASSWORD ENDEE_ROOT_TOKEN ENDEE_TOKEN S3_BUCKET
# Backs up the 10M collections that "./run.sh 10m" left on the database server to S3, under the file names that tests 2, 4, 5 and 6
# restore from (S3_KEYS in engine/ram_disk/ram_disk.py, folder S3_BACKUP in config.sh). The data is streamed server -> this client -> S3;
# nothing is written to this client's disk.
#   ./backup_10m.sh                  all five databases, one after the other
#   ./backup_10m.sh qdrant redis     only some          FORCE=1 ./backup_10m.sh   overwrite backups that already exist
#   QDRANT_COLL=<name> ENDEE_COLL=<name> use other collection names (to try the script on small ones; also set S3_BACKUP to a test folder)
# Each database is started or stopped as needed (Milvus and Vespa are stopped for the copy and stay stopped). Needs about as much free
# disk on the database server as the collection (Qdrant writes a snapshot there first and deletes it). The only changes on the server
# are those temporary files; the collections themselves stay where they are.
SSH=(ssh -o BatchMode=yes "$SSH_TARGET")
RAM="$ENGINE_DIR/ram_disk"
DBS=("$@"); [ ${#DBS[@]} = 0 ] && DBS=(redis qdrant endee milvus vespa)
log() { echo "[$(date '+%F %T')] $*"; }
key_of() { (cd "$RAM" && "$PY" -c "import ram_disk as r; print(r.S3_KEYS['$1'])"); }
db_up() { "${SSH[@]}" "cd $DB_BUILDS && ./db.sh stop all >/dev/null 2>&1; ./db.sh start $1 >/dev/null 2>&1; true"; sleep 20; }
to_s3() {   # to_s3 <key> <command run on the server that writes the backup to stdout>
  local dest="$S3_BACKUP/$1"; shift
  if aws s3 ls "$dest" >/dev/null 2>&1 && [ "${FORCE:-0}" != 1 ]; then log "  $dest exists - skipped (FORCE=1 overwrites)"; return 0; fi
  "${SSH[@]}" "$1" | aws s3 cp - "$dest" --expected-size 30000000000
  local n; n="$(aws s3api head-object --bucket "$S3_BUCKET" --key "${dest#s3://$S3_BUCKET/}" --query ContentLength --output text)"
  if [ "$n" -lt 100000 ]; then aws s3 rm "$dest" >/dev/null; log "  FAILED: only $n bytes uploaded (an error message, not a backup) - removed"; exit 1; fi
  log "  uploaded $dest ($n bytes)"
}
for db in "${DBS[@]}"; do
  key="$(key_of "$db")"; log "===== $db -> $S3_BACKUP/$key"
  case "$db" in
    redis)
      db_up redis
      "${SSH[@]}" "docker exec redis redis-cli -a $REDIS_PASSWORD --no-auth-warning SAVE" | grep -q OK || { log "  Redis SAVE failed"; exit 1; }
      to_s3 "$key" "sudo cat $DB_BUILDS/redis/volumes/redis/dump.rdb" ;;
    qdrant)
      db_up qdrant; coll="${QDRANT_COLL:-q10m_filter_turbo16}"
      snap="$("${SSH[@]}" "curl -s -m 7200 -X POST 'localhost:6333/collections/$coll/snapshots?wait=true'" | sed -n 's/.*"name":"\([^"]*\)".*/\1/p')"
      [ -n "$snap" ] || { log "  Qdrant snapshot failed (is $coll on the server?)"; exit 1; }
      to_s3 "$key" "curl -s -m 14400 localhost:6333/collections/$coll/snapshots/$snap"
      "${SSH[@]}" "curl -s -m 600 -X DELETE localhost:6333/collections/$coll/snapshots/$snap >/dev/null" ;;
    endee)
      "${SSH[@]}" "curl -sf -m 5 localhost:8080/api/v2/health" >/dev/null || { log "  ndd is not running: start it with ../engine/endee_tmux.sh restart"; exit 1; }
      "${SSH[@]}" "cd $DB_BUILDS && ./db.sh stop all >/dev/null 2>&1; true"
      A="Authorization: $ENDEE_TOKEN"; bk=e10m_backup_$(date +%s); ENDEE_COLL="${ENDEE_COLL:-e10m_int16_labels}"
      "${SSH[@]}" "curl -s -m 600 -X POST localhost:8080/api/v2/collection/$ENDEE_COLL/backup -H '$A' -H 'Content-Type: application/json' -d '{\"name\":\"$bk\"}'" >/dev/null
      for i in $(seq 1 2160); do   # wait up to 3 hours for the backup to finish
        st="$("${SSH[@]}" "curl -s -m 10 -H '$A' localhost:8080/api/v2/status/backup")"
        case "$st" in *"\"backup_id\":\"$bk\""*'"completed"'*) break ;; *"\"backup_id\":\"$bk\""*'"failed"'*|*'"error":"'*) log "  Endee backup failed: $st"; exit 1 ;; esac; sleep 5
      done
      # the download API refused every token we tried (401), so the finished tar is read from the data folder (database "bench")
      to_s3 "$key" "cat $NDD_DIR/data/backups/bench/$bk.tar"
      "${SSH[@]}" "rm -f $NDD_DIR/data/backups/bench/$bk.tar" ;;
    milvus)
      "${SSH[@]}" "cd $DB_BUILDS && ./db.sh stop all >/dev/null 2>&1; true"
      to_s3 "$key" "sudo tar cpf - -C $DB_BUILDS/milvus/volumes etcd minio" ;;
    vespa)
      "${SSH[@]}" "cd $DB_BUILDS && ./db.sh stop all >/dev/null 2>&1; cd $DB_BUILDS/vespa && docker compose -p vespa down >/dev/null 2>&1; true"
      to_s3 "$key" "sudo tar cpf - -C /var/lib/docker/volumes/vespa_vespa-var/_data ." ;;
    *) log "unknown database: $db"; exit 1 ;;
  esac
done
log "##### done"
