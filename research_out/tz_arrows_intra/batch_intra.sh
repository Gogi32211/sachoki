#!/bin/bash
# TZ_ARROWS_INTRA batch: 4h then 1h — build → arrows (25 codes) → classify → phase. One heavy job at a time: waits for the nightly
# update, a free machine (memory ≥ 40 % free) and a responsive backend before each heavy step.
cd /Users/sachoki/Desktop/sachoki-desktop
PY="taskpolicy -t 2 -l 2 backend/.venv/bin/python"; D=research_out/tz_arrows_intra
CODES="Z6 Z2G Z9 Z4 Z5 Z2 Z3 Z1 Z7 Z1G Z11 Z12 Z10 T2G T2 T4 T9 T1 T3 T5 T1G T6 T10 T12 T11"
waitfree() {
  while true; do
    if [ -e /tmp/sachoki_update.lock ] || pgrep -f "update_all|orchestrator run|update_intraday_db|brain.fullbook|brain.daily" >/dev/null; then sleep 120; continue; fi
    FREE=$(memory_pressure | awk -F': ' '/free percentage/{gsub("%","",$2); print $2}')
    [ "${FREE:-0}" -ge 40 ] && curl -s -m 5 -o /dev/null http://127.0.0.1:8080/api/health && break
    sleep 120
  done
}
for TF in 4h 1h; do
  waitfree; echo "$(date +%H:%M) $TF build" >> $D/batch.log
  $PY $D/build_intra.py $TF > $D/build_$TF.out 2>&1 || { echo "$(date +%H:%M) $TF build FAILED/contract" >> $D/batch.log; continue; }
  echo "$(date +%H:%M) $TF arrows" >> $D/batch.log; : > $D/run_$TF.out
  for C in $CODES; do                                   # one code per process → the nightly / Brain never overlaps a long run
    waitfree; $PY $D/run_intra.py $TF $C >> $D/run_$TF.out 2>&1 || echo "$(date +%H:%M) $TF $C FAILED" >> $D/batch.log
  done
  python3 research_out/tz_arrows_tf/classify_tf.py ../tz_arrows_intra/$TF >> $D/batch.log 2>&1
  $PY $D/phase_intra.py $TF > $D/phase_$TF.out 2>&1 || echo "$(date +%H:%M) $TF phase FAILED" >> $D/batch.log
  echo "$(date +%H:%M) $TF done" >> $D/batch.log
done
echo "$(date +%H:%M) BATCH END" >> $D/batch.log
