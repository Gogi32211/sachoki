#!/bin/bash
# 2026-12-03 user: rotation BEFORE 15m. Wait for tonight's nightly, run SECTOR_ROTATION_V1, then the 15m arrows batch.
cd /Users/sachoki/Desktop/sachoki-desktop
while [ "$(date +%H%M)" -lt 0040 ]; do sleep 60; done
while true; do
  if [ -e /tmp/sachoki_update.lock ] || pgrep -f "update_all|orchestrator run|update_intraday_db|intraday_bars_cache|brain.fullbook|brain.daily" >/dev/null; then sleep 120; continue; fi
  FREE=$(memory_pressure | awk -F': ' '/free percentage/{gsub("%","",$2); print $2}')
  [ "${FREE:-0}" -ge 40 ] && curl -s -m 5 -o /dev/null http://127.0.0.1:8080/api/health && break
  sleep 120
done
echo "$(date +%H:%M) rotation start" >> research_out/sector_rotation_v1/chain.log
taskpolicy -t 2 -l 2 backend/.venv/bin/python research_out/sector_rotation_v1/run.py > research_out/sector_rotation_v1/run.out 2>&1
echo "$(date +%H:%M) rotation exit $?" >> research_out/sector_rotation_v1/chain.log
bash research_out/tz_arrows_intra/batch_15m.sh
echo "$(date +%H:%M) 15m batch exit $?" >> research_out/sector_rotation_v1/chain.log
