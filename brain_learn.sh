#!/bin/bash
# brain_learn.sh — the brain's daily self-learning pass (launchd, 11:00 Tbilisi), driven via the
# BACKEND API (curl). The backend has Full Disk Access, so it does all the brain/*.json reads and
# writes; this shell never touches the TCC-protected project files itself (running python directly
# here EPERM'd once when macOS re-evaluated Desktop-folder access). Fully isolated to brain/ files.
#   calibrate (own closed trades) + revalidate (data) — DAILY
#   miner (self-discovery, HEAVY) — once a week, the morning after the week's last session; restart backend if it promoted combos.
set -uo pipefail
PORT="${BACKEND_PORT:-8080}"
BASE="http://127.0.0.1:$PORT/api/brain"
LOG="$HOME/Library/Logs/sachoki_brainlearn.log"
ts() { date '+%Y-%m-%d %H:%M:%S %Z'; }

echo "[$(ts)] brain_learn start" >> "$LOG"
if ! curl -sf --max-time 5 "$BASE/regime" >/dev/null 2>&1; then
  echo "[$(ts)] backend :$PORT down — skip" >> "$LOG"; exit 0
fi

# 1) outcome-learning (own closed trades) — cheap
echo "[$(ts)] calibrate:" >> "$LOG"
curl -s --max-time 120 "$BASE/learn?apply=true" >> "$LOG" 2>&1; echo "" >> "$LOG"

# 2) data-learning (re-path-sim every live edge) — warms the frame, ~2min
# max-time 1800: since 2026-09-04 the run outgrew the old 400s and curl cut it off silently every day.
# max-time 3000 (2026-10-26): the rewritten revalidate took 24 min on a cold frame while the app was in use.
echo "[$(ts)] revalidate:" >> "$LOG"
# max-time 5400 (2026-12-23): 53 min on a cold frame with swap full — curl gave up 3 min before the result was saved.
curl -s --max-time 5400 "$BASE/revalidate?apply=true" >> "$LOG" 2>&1
RC=$?; echo "" >> "$LOG"
[ "$RC" -ne 0 ] && echo "[$(ts)] revalidate curl failed rc=$RC (28 = timeout)" >> "$LOG"

# 3) self-discovery — once a week, the morning after the week's last session. max-time outlasts the ~30-45min run.
# 2026-12-30: this ran on Saturdays only, but with a closed Friday (25 Dec, 1 Jan) there is no Saturday run and the miner was
# skipped for the week. Same rule as update_all.sh: ask the exchange calendar; if that check itself fails, the Saturday rule decides.
PROMOTED=0
ROOT="$(cd "$(dirname "$0")" && pwd)"
(cd "$ROOT/backend" && .venv/bin/python -W ignore week_box.py --week-over) >/dev/null 2>&1; WEEK_RC=$?
if [ "$WEEK_RC" = "0" ] || { [ "$WEEK_RC" != "3" ] && [ "$(date +%u)" = "6" ]; }; then
  echo "[$(ts)] miner (weekly):" >> "$LOG"
  MINE="$(curl -s --max-time 3600 "$BASE/mine?apply=true" 2>&1)"
  echo "$MINE" >> "$LOG"; echo "" >> "$LOG"
  PROMOTED="$(printf '%s' "$MINE" | /usr/bin/python3 -c 'import sys,json
try: print(len(json.load(sys.stdin).get("promoted",[])))
except Exception: print(0)' 2>/dev/null || echo 0)"
else
  echo "[$(ts)] miner skipped (weekly — the week is not over)" >> "$LOG"
fi

# 4) if the miner promoted combos, restart backend so they build + fire live (11:00 = safe window)
if [ "${PROMOTED:-0}" -gt 0 ] 2>/dev/null; then
  echo "[$(ts)] promoted $PROMOTED combos → restarting backend" >> "$LOG"
  launchctl kickstart -k "gui/$(id -u)/com.sachoki.backend" >> "$LOG" 2>&1 || true
fi
echo "[$(ts)] brain_learn done" >> "$LOG"
