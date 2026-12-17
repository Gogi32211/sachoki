#!/bin/bash
# paper_loop.sh — the autonomous PAPER trading loop, fired at US market open (launchd).
# NO real money / NO broker — it only drives the brain's paper book via the backend API:
#   1. auto-CLOSE positions that hit the validated exit (structural stop / 25% trail / 60-bar)
#   2. auto-TAKE today's allocated BUYs into the paper book
# Both run INSIDE the backend (Full Disk Access) via curl, so this shell never touches the
# TCC-protected project files itself. Closed trades feed the autopsy → calibrate learning loop.
set -uo pipefail
PORT="${BACKEND_PORT:-8080}"
BASE="http://127.0.0.1:$PORT/api/brain"
LOG="$HOME/Library/Logs/sachoki_paperloop.log"
ts() { date '+%Y-%m-%d %H:%M:%S %Z'; }

echo "[$(ts)] paper_loop start" >> "$LOG"
# 2026-11-11 (user "ki egre gaakete. agar gaichedos sistema"): wait for a still-running nightly update_all.sh — the loop
# and the nightly's tail (lake build, stores) together pushed the 16 GB machine into swap. The fills read only COMPLETE
# daily bars (already in once the nightly's 1D step is past), so waiting changes no price. Bounded: at 23:30 Tbilisi go
# anyway (auto-take must finish on the same Tbilisi date, ROUTINE.md).
LOCK="/tmp/sachoki_update.lock"; waited=0
while [ -e "$LOCK" ] && kill -0 "$(cat "$LOCK" 2>/dev/null)" 2>/dev/null; do
  [ "$(date +%H%M)" -ge 2330 ] && { echo "[$(ts)] nightly still running at 23:30 — going anyway" >> "$LOG"; break; }
  [ $waited -eq 0 ] && echo "[$(ts)] nightly update still running (pid $(cat "$LOCK")) — waiting for it to finish" >> "$LOG"
  sleep 60; waited=$((waited + 1))
done
[ $waited -gt 0 ] && echo "[$(ts)] waited ${waited} min for the nightly" >> "$LOG"
# 2026-11-26 (routine): the stores live on the external SSD (data -> /Volumes/QUANT_RESEARCH). On 11-25 the Mac slept
# through 18:35, launchd fired the loop on wake at 23:32 before the SSD was mounted, and both calls failed with
# "studio_analytics.duckdb ... does not exist". Wait for the volume (mount table only — no TCC file access), bounded:
# 30 min and never past 23:50 Tbilisi; still missing → skip with a clear line (the next in-window run catches up from bars).
VOL="/Volumes/QUANT_RESEARCH"; vwait=0
until mount | grep -q " on $VOL "; do
  if [ $vwait -ge 30 ] || [ "$(date +%H%M)" -ge 2350 ]; then
    echo "[$(ts)] data volume $VOL not mounted after ${vwait} min — skip" >> "$LOG"
    echo "[$(ts)] paper_loop done" >> "$LOG"; exit 0
  fi
  [ $vwait -eq 0 ] && echo "[$(ts)] data volume $VOL not mounted — waiting for it" >> "$LOG"
  sleep 60; vwait=$((vwait + 1))
done
[ $vwait -gt 0 ] && echo "[$(ts)] waited ${vwait} min for the data volume" >> "$LOG"
# backend up? 2026-12-17 (routine): one 5 s probe skipped the whole day while the backend was UP but busy (a UI tab
# polling /api/premarket in 200-ticker batches; apscheduler logged a 3-min-late job at 18:33). Probe up to 10× (30 s
# timeout, 60 s apart, ≈ 15 min, never past 23:50 Tbilisi) before giving up; "down" now means it never answered.
btry=0
until curl -sf --max-time 30 "$BASE/regime" >/dev/null 2>&1; do
  btry=$((btry + 1))
  if [ $btry -ge 10 ] || [ "$(date +%H%M)" -ge 2350 ]; then
    echo "[$(ts)] backend :$PORT not answering after ${btry} probes — skip" >> "$LOG"; exit 0
  fi
  [ $btry -eq 1 ] && echo "[$(ts)] backend :$PORT not answering (busy or down) — retrying every 60 s" >> "$LOG"
  sleep 60
done
[ $btry -gt 0 ] && echo "[$(ts)] backend answered after ${btry} failed probe(s)" >> "$LOG"
# 1) exits first (free slots) — up to 200s (frame may need warming)
echo "[$(ts)] auto-close:" >> "$LOG"
curl -s --max-time 260 "$BASE/auto-close?apply=true" >> "$LOG" 2>&1; echo "" >> "$LOG"
# 2) then take today's allocated BUYs
echo "[$(ts)] auto-take:" >> "$LOG"
# 2026-11-02: the decision pass takes ~20 min on a cold frame (run_universe over ~450 fires + the 📙 shadow book); with
# --max-time 260 curl gave up and the log held an empty response while the backend finished the run on its own.
curl -s --max-time 2400 "$BASE/auto-take?apply=true" >> "$LOG" 2>&1; rc=$?; echo "" >> "$LOG"
[ $rc -ne 0 ] && echo "[$(ts)] auto-take curl exit $rc (28 = timeout; the backend may still finish — see reports/brain_daily/runs.jsonl)" >> "$LOG"
# 📈 E1 paper book (2026-11-29, user ✅): books every complete session after the last one (idempotent, read-only DB, own file)
echo "[$(ts)] e1book:" >> "$LOG"
curl -s --max-time 300 "$BASE/e1book?update=true" | head -c 2000 >> "$LOG" 2>&1; echo "" >> "$LOG"
# 🌡 SLOTS paper book (2026-12-14, user ✅): STRICT's own trades with the vol-target slot limit — mirrors book.json AFTER
# auto-close / auto-take have booked the day (idempotent, read-only DB, own file brain/book_slots.json; STRICT is not touched)
echo "[$(ts)] slotbook:" >> "$LOG"
curl -s --max-time 300 "$BASE/slotbook?update=true" | head -c 2000 >> "$LOG" 2>&1; echo "" >> "$LOG"
echo "[$(ts)] paper_loop done" >> "$LOG"
