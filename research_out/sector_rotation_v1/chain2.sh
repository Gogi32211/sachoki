#!/bin/bash
# Fixed 2026-12-03 00:40: the nightly starts 90 min after the NYSE close (backend/nightly_gate.py → 17:30 ET = 02:30 Tbilisi), not 00:30.
# Rotation runs NOW (when the machine is free); the 15m batch waits until tonight's nightly has started AND finished.
cd /Users/sachoki/Desktop/sachoki-desktop
free_now() {
  [ -e /tmp/sachoki_update.lock ] && return 1
  pgrep -f "update_all|orchestrator run|update_intraday_db|intraday_bars_cache|brain.fullbook|brain.daily" >/dev/null && return 1
  FREE=$(memory_pressure | awk -F': ' '/free percentage/{gsub("%","",$2); print $2}')
  [ "${FREE:-0}" -ge 40 ] && curl -s -m 5 -o /dev/null http://127.0.0.1:8080/api/health
}
until free_now; do sleep 120; done
echo "$(date +%H:%M) rotation start" >> research_out/sector_rotation_v1/chain.log
taskpolicy -t 2 -l 2 backend/.venv/bin/python research_out/sector_rotation_v1/run.py > research_out/sector_rotation_v1/run.out 2>&1
echo "$(date +%H:%M) rotation exit $?" >> research_out/sector_rotation_v1/chain.log
# 15m: wait for tonight's nightly to START (lock appears, gate 02:30) and then to FINISH
until [ -e /tmp/sachoki_update.lock ] || [ "$(date +%H%M)" -ge 0900 ]; do sleep 120; done
until free_now; do sleep 120; done
echo "$(date +%H:%M) 15m start" >> research_out/sector_rotation_v1/chain.log
bash research_out/tz_arrows_intra/batch_15m.sh
echo "$(date +%H:%M) 15m batch exit $?" >> research_out/sector_rotation_v1/chain.log
