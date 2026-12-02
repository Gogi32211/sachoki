#!/bin/bash
# TZ_ARROWS_INTRA 15m (PLAN_15M.md): waits for tonight's nightly update, then build → arrows (one code per process) → classify → phase.
cd /Users/sachoki/Desktop/sachoki-desktop
PY="taskpolicy -t 2 -l 2 backend/.venv/bin/python"; D=research_out/tz_arrows_intra; TF=15m
CODES="Z6 Z2G Z9 Z4 Z5 Z2 Z3 Z1 Z7 Z1G Z11 Z12 Z10 T2G T2 T4 T9 T1 T3 T5 T1G T6 T10 T12 T11"
# the nightly starts 00:30 (Tue-Sat): never start before it has begun and ended
while [ "$(date +%H%M)" -lt 0040 ]; do sleep 60; done
waitfree() {
  while true; do
    if [ -e /tmp/sachoki_update.lock ] || pgrep -f "update_all|orchestrator run|update_intraday_db|intraday_bars_cache|brain.fullbook|brain.daily" >/dev/null; then sleep 120; continue; fi
    FREE=$(memory_pressure | awk -F': ' '/free percentage/{gsub("%","",$2); print $2}')
    [ "${FREE:-0}" -ge 40 ] && curl -s -m 5 -o /dev/null http://127.0.0.1:8080/api/health && break
    sleep 120
  done
}
waitfree; echo "$(date +%H:%M) $TF build" >> $D/batch_15m.log
$PY $D/build_intra.py $TF > $D/build_$TF.out 2>&1 || { echo "$(date +%H:%M) $TF build FAILED/contract" >> $D/batch_15m.log; exit 1; }
echo "$(date +%H:%M) $TF arrows" >> $D/batch_15m.log; : > $D/run_$TF.out
for C in $CODES; do
  waitfree; $PY $D/run_intra.py $TF $C >> $D/run_$TF.out 2>&1 || echo "$(date +%H:%M) $TF $C FAILED" >> $D/batch_15m.log
done
python3 research_out/tz_arrows_tf/classify_tf.py ../tz_arrows_intra/$TF >> $D/batch_15m.log 2>&1
waitfree; $PY $D/phase_intra.py $TF > $D/phase_$TF.out 2>&1 || echo "$(date +%H:%M) $TF phase FAILED" >> $D/batch_15m.log
echo "$(date +%H:%M) BATCH END" >> $D/batch_15m.log
