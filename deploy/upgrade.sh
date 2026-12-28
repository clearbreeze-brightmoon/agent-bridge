#!/bin/sh
# agent-bridge 0.4.5 upgrade (router; script revision 2026-12-27,
# binary unchanged): doctor gate -> stop board -> backup -> replace
# binary -> start -> health check -> auto-rollback.
# Run on the router from the directory containing this script.
#
# Ordering guarantees (external review conditions):
# - The board process is stopped and confirmed exited BEFORE any
#   data file is copied for backup, and again before rollback
#   restores data, so a live process can never write the ledger or
#   steer.log underneath the copy. Rollback then starts the old
#   binary and health-verifies it.
# - The health-check port comes from the service env file
#   (TASKBOARD_PORT), never hardcoded; 8931 is only the fallback
#   when the env file does not set it (same default as the binary).
# - Backup failure aborts; if the board was already stopped it is
#   restarted on the old binary first. Old backups keep newest 3.
set -u
SRC="$(cd "$(dirname "$0")" && pwd)"
DEST="${TASKBOARD_DEST:-/mnt/data/taskboard}"
INIT="${TASKBOARD_INIT:-/etc/init.d/taskboard}"
DATE="$(date +%Y%m%d-%H%M%S)"
BACKUP="$DEST/backup-pre-0.4.5-$DATE"
KEEP_BACKUPS="${TASKBOARD_KEEP_BACKUPS:-3}"
STOP_TIMEOUT="${TASKBOARD_STOP_TIMEOUT:-15}"
HEALTH_TIMEOUT="${TASKBOARD_HEALTH_TIMEOUT:-30}"
fail() { echo "FAIL: $1" >&2; exit 1; }

[ -x "$SRC/taskboard" ] || fail "taskboard binary missing next to upgrade.sh"
[ -d "$DEST" ] || fail "dest $DEST not found (set TASKBOARD_DEST)"

# Load the service env exactly as the init script does ($DEST/env;
# taskboard.env accepted for older installs, env wins if both).
# Script-owned vars are restored afterwards in case env sets them.
_keep="$DEST|$INIT|$KEEP_BACKUPS|$STOP_TIMEOUT|$HEALTH_TIMEOUT"
for envf in "$DEST/taskboard.env" "$DEST/env"; do
  if [ -f "$envf" ]; then set -a; . "$envf"; set +a; fi
done
DEST="${_keep%%|*}"; _keep="${_keep#*|}"
INIT="${_keep%%|*}"; _keep="${_keep#*|}"
KEEP_BACKUPS="${_keep%%|*}"; _keep="${_keep#*|}"
STOP_TIMEOUT="${_keep%%|*}"; HEALTH_TIMEOUT="${_keep#*|}"
PORT="${TASKBOARD_PORT:-8931}"
case "$PORT" in ''|*[!0-9]*) fail "TASKBOARD_PORT=$PORT is not numeric";; esac
[ "$PORT" -ge 1 ] && [ "$PORT" -le 65535 ] || fail "TASKBOARD_PORT=$PORT out of range 1-65535"
LOCK_FILE="${TASKBOARD_DB:-${TASKBOARD_DATA_DIR:-$DEST}/tasks.json}.lock"
echo "Board port (from env): $PORT"

# Pids of board processes serving $DEST: the instance-lock holder
# plus a /proc cmdline scan for "$DEST/taskboard". A pid is only
# reported if its cmdline really names the board binary, so a
# recycled pid in a stale lock file is never signalled.
board_pids() {
  seen=" "
  if [ -f "$LOCK_FILE" ]; then
    p="$(cat "$LOCK_FILE" 2>/dev/null)"
    case "$p" in ''|*[!0-9]*) p="";; esac
    if [ -n "$p" ] && [ -r "/proc/$p/cmdline" ] && \
       tr '\0' ' ' < "/proc/$p/cmdline" 2>/dev/null | grep -q "taskboard"; then
      echo "$p"; seen="$seen$p "
    fi
  fi
  for d in /proc/[0-9]*; do
    p="${d#/proc/}"
    [ "$p" = "$$" ] && continue
    case "$seen" in *" $p "*) continue;; esac
    [ -r "$d/cmdline" ] || continue
    if tr '\0' ' ' < "$d/cmdline" 2>/dev/null | grep -qF "$DEST/taskboard"; then
      echo "$p"; seen="$seen$p "
    fi
  done
}

wait_gone() { # seconds
  i=0
  while [ $i -lt "$1" ]; do
    [ -z "$(board_pids)" ] && return 0
    i=$((i+1)); sleep 1
  done
  [ -z "$(board_pids)" ]
}

# Stop via init script (procd: also disables respawn), then verify
# the process is really gone; escalate TERM -> KILL on leftovers
# (manual runs the init script does not own). Returns nonzero if
# anything is still alive after STOP_TIMEOUT + escalation.
stop_board() {
  if [ -x "$INIT" ]; then "$INIT" stop >/dev/null 2>&1 || true; fi
  wait_gone "$STOP_TIMEOUT" && return 0
  pids="$(board_pids)"
  [ -n "$pids" ] && kill $pids 2>/dev/null
  wait_gone 5 && return 0
  pids="$(board_pids)"
  [ -n "$pids" ] && kill -9 $pids 2>/dev/null
  wait_gone 5
}

start_board() {
  if [ -x "$INIT" ] && "$INIT" start >/dev/null 2>&1; then return 0; fi
  # No init script (or it failed): direct run with the env already
  # exported above; the single-instance lock refuses a double start.
  ( cd "$DEST" && TASKBOARD_DATA_DIR="${TASKBOARD_DATA_DIR:-$DEST}" \
      "$DEST/taskboard" >> "$DEST/taskboard.log" 2>&1 & )
}

health_ok() { # optional expected version
  i=0
  while [ $i -lt "$HEALTH_TIMEOUT" ]; do
    i=$((i+1)); sleep 1
    H="$(wget -T 2 -qO- "http://127.0.0.1:$PORT/health" 2>/dev/null || true)"
    case "$H" in *'"ok":true'*)
      if [ -z "${1:-}" ]; then return 0; fi
      case "$H" in *'"version":"'"$1"'"'*) return 0;; esac;;
    esac
  done
  return 1
}

# Doctor gate with the NEW binary against the live data dir/env.
# Read-only, so it runs before downtime: a failed gate changes
# nothing and the old board keeps serving.
TASKBOARD_DATA_DIR="${TASKBOARD_DATA_DIR:-$DEST}" "$SRC/taskboard" doctor || fail "doctor gate failed; nothing changed"

# Stop first, confirm exit, only then copy data for the backup.
stop_board || fail "board process did not exit; aborting before backup, nothing changed"
echo "Board stopped."

mkdir -p "$BACKUP" || { start_board; fail "cannot create backup dir $BACKUP; old board restarted"; }
# Backup is mandatory: any copy failure aborts (old board restarted).
backup_failed=""
for f in taskboard tasks.json tasks.json.bak tasks.json.bak2 steer.log file-secret; do
  if [ -e "$DEST/$f" ]; then
    cp -a "$DEST/$f" "$BACKUP/" && [ -e "$BACKUP/$f" ] || backup_failed="$f"
    [ -n "$backup_failed" ] && break
  fi
done
if [ -z "$backup_failed" ] && [ -e "$DEST/taskboard" ] && [ ! -x "$BACKUP/taskboard" ]; then
  backup_failed="taskboard (backup not executable)"
fi
if [ -n "$backup_failed" ]; then
  start_board
  fail "backup of $backup_failed failed; aborting, old board restarted"
fi
sync
echo "Backup: $BACKUP"

if ! { cp "$SRC/taskboard" "$DEST/taskboard.new" && chmod 755 "$DEST/taskboard.new" && mv "$DEST/taskboard.new" "$DEST/taskboard"; }; then
  rm -f "$DEST/taskboard.new"
  start_board
  fail "install binary failed; old board restarted"
fi
start_board

if ! health_ok "0.4.5"; then
  echo "Health check failed on port $PORT, rolling back binary and data from $BACKUP" >&2
  # Kill the new process and confirm exit before restoring data.
  if ! stop_board; then
    fail "new board process did not exit; NOT restoring data under a live process, manual intervention needed (backup: $BACKUP)"
  fi
  for f in taskboard tasks.json tasks.json.bak tasks.json.bak2 steer.log file-secret; do
    if [ -e "$BACKUP/$f" ]; then
      cp -a "$BACKUP/$f" "$DEST/$f" || echo "WARN: rollback restore of $f failed" >&2
    else
      rm -f "$DEST/$f"  # did not exist pre-upgrade; remove new-version file
    fi
  done
  chmod 755 "$DEST/taskboard" 2>/dev/null
  sync
  start_board
  if health_ok ""; then
    fail "rolled back and old board healthy on port $PORT; check $DEST/taskboard.log"
  else
    fail "rolled back but old board NOT healthy on port $PORT; manual intervention needed (backup: $BACKUP)"
  fi
fi

# Retention: keep newest $KEEP_BACKUPS backup-pre-* dirs (success only).
ls -dt "$DEST"/backup-pre-* 2>/dev/null | tail -n "+$((KEEP_BACKUPS + 1))" | while read -r old; do
  case "$old" in "$DEST"/backup-pre-*) rm -rf "$old"; echo "Pruned old backup: $old";; esac
done
echo "Upgrade OK (0.4.5). Backup: $BACKUP"
