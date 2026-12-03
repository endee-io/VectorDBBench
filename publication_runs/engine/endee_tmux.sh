#!/usr/bin/env bash
# Equivalent to: Ctrl-C in the tmux window, then start ndd again with the same settings. Data on disk is untouched.
#   ./endee_tmux.sh restart      ./endee_tmux.sh status
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/settings.sh"
SESSION="${ENDEE_TMUX_SESSION:-ndd}"
START_CMD="cd ${NDD_DIR} && ulimit -n 5000; NDD_DATA_DIR=${NDD_DIR}/data NDD_NUM_PARALLEL_INSERTS=8 NDD_SERVER_PORT=8080 NDD_ROOT_TOKEN=${ENDEE_ROOT_TOKEN:-${ENDEE_ROOT_TOKEN}} ./build/ndd"
pid_of() { ssh -n "$SSH_TARGET" "pgrep -f '^./build/ndd' | head -1"; }
case "${1:-}" in
  status) echo "ndd pid: $(pid_of)"; curl -s -m 5 "http://$DB_HOST:8080/api/v2/health"; echo ;;
  restart)
    old=$(pid_of)
    if [ -n "$old" ]; then
      ssh -n "$SSH_TARGET" "tmux send-keys -t $SESSION C-c"
      for i in $(seq 1 "${NDD_STOP_WAIT:-120}"); do ssh -n "$SSH_TARGET" "kill -0 $old 2>/dev/null" || break; sleep 1; done
      if ssh -n "$SSH_TARGET" "kill -0 $old 2>/dev/null"; then echo "ndd (pid $old) did not stop after Ctrl-C within ${NDD_STOP_WAIT:-120}s"; exit 1; fi
    fi
    ssh -n "$SSH_TARGET" "tmux has-session -t $SESSION 2>/dev/null || tmux new-session -d -s $SESSION"
    ssh -n "$SSH_TARGET" "tmux send-keys -t $SESSION '$START_CMD' Enter"
    for i in $(seq 1 180); do
      new=$(pid_of)
      [ -n "$new" ] && [ "$new" != "$old" ] && curl -sf -m 3 "http://$DB_HOST:8080/api/v2/health" >/dev/null && { echo "ndd restarted (pid ${old:-none} -> $new)"; exit 0; }
      sleep 1
    done
    echo "ndd did not come back within 180s"; exit 1 ;;
  *) echo "usage: $0 restart|status"; exit 1 ;;
esac
