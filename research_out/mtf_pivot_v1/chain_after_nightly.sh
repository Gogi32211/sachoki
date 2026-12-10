#!/bin/zsh
# MTF_PIVOT_V1 + FAKE_BREAK_V1 heavy steps, one at a time, AFTER tonight's nightly (one heavy job at a time on 16 GB).
cd /Users/sachoki/Desktop/sachoki-desktop
PY=backend/.venv/bin/python
LOG=research_out/mtf_pivot_v1/chain.log
echo "$(date '+%F %T') waiting for the nightly (START after 2026-12-10 02:00 and DONE)" >> $LOG
while true; do
  st=$(grep -n "START full daily update" ~/Library/Logs/sachoki_update.log | tail -1 | grep -c "2026-12-10")
  dn=$(tail -400 ~/Library/Logs/sachoki_update.log | grep -c "2026-12-10.*DONE — STATUS")
  if [[ $st -ge 1 && $dn -ge 1 && ! -e /tmp/sachoki_update.lock ]]; then break; fi
  sleep 120
done
echo "$(date '+%F %T') nightly done: $(tail -400 ~/Library/Logs/sachoki_update.log | grep 'DONE — STATUS' | tail -1)" >> $LOG
run() { echo "$(date '+%F %T') ▶ $1" >> $LOG; shift; taskpolicy -t2 -l2 nice -n 10 "$@" >> $LOG 2>&1; echo "$(date '+%F %T') ◀ exit $?" >> $LOG; }
run "4H/1H arrows 2004-21 backfill" $PY backend/hist_build/hist_arrows_rowscore.py intra_hist
run "MTF_PIVOT signals" $PY research_out/mtf_pivot_v1/signals.py
run "MTF_PIVOT analyze" $PY research_out/mtf_pivot_v1/analyze.py
run "FAKE_BREAK real" $PY research_out/fake_break_v1/features.py real
run "FAKE_BREAK null" $PY research_out/fake_break_v1/features.py null
echo "$(date '+%F %T') chain done" >> $LOG
