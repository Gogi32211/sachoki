#!/bin/bash
# heartbeat.sh — 🫀 Brain heartbeat (launchd com.sachoki.heartbeat; Tue-Sat 11:30 morning, Mon-Fri 20:30 evening).
# Asks the backend (it has the disk access) to run brain/heartbeat.py, then raises a macOS notification when the
# result is yellow or red. A backend that does not answer is itself a red alarm. Read-only: changes nothing.
set -uo pipefail
PORT="${BACKEND_PORT:-8080}"
LOG="$HOME/Library/Logs/sachoki_heartbeat.log"
MODE="${1:-auto}"
ts() { date '+%Y-%m-%d %H:%M:%S %Z'; }
notify() { /usr/bin/osascript -e "display notification \"$2\" with title \"🫀 Brain heartbeat\" subtitle \"$1\" sound name \"Basso\"" >/dev/null 2>&1; }

echo "[$(ts)] heartbeat $MODE" >> "$LOG"
OUT=$(curl -s --max-time 300 "http://127.0.0.1:$PORT/api/brain/heartbeat?mode=$MODE")
if [ -z "$OUT" ]; then
  echo "[$(ts)] backend :$PORT did not answer" >> "$LOG"
  notify "🔴 RED" "backend :$PORT is not answering — the Brain cannot run"
  exit 0
fi
echo "$OUT" >> "$LOG"
STATUS=$(printf '%s' "$OUT" | /usr/bin/python3 -c 'import json,sys; print(json.load(sys.stdin).get("status","red"))' 2>/dev/null || echo red)
MSG=$(printf '%s' "$OUT" | /usr/bin/python3 -c 'import json,sys; d=json.load(sys.stdin); print(" · ".join(p["msg"] for p in d.get("problems",[]))[:230].replace("\"","'"'"'"))' 2>/dev/null || echo "unreadable heartbeat answer")
case "$STATUS" in
  red)    notify "🔴 RED" "$MSG" ;;
  yellow) notify "🟡 YELLOW" "$MSG" ;;
  *)      : ;;
esac
echo "[$(ts)] status $STATUS" >> "$LOG"
