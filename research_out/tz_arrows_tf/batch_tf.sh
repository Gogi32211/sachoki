#!/bin/bash
# TZ_ARROWS_TF batch: 1w then 1m, all 25 codes, one heavy job at a time, never during the nightly update.
cd /Users/sachoki/Desktop/sachoki-desktop
PY="taskpolicy -t 2 -l 2 backend/.venv/bin/python"; D=research_out/tz_arrows_tf
CODES="Z6 Z2G Z9 Z4 Z5 Z2 Z3 Z1 Z7 Z1G Z11 Z12 Z10 T2G T2 T4 T9 T1 T3 T5 T1G T6 T10 T12 T11"
for TF in 1w 1m; do
  while [ -e /tmp/sachoki_update.lock ] || pgrep -f "update_all|orchestrator run|update_intraday_db" >/dev/null; do sleep 120; done
  echo "$(date +%H:%M) $TF start" >> $D/batch.log
  $PY $D/run_tf.py $TF $CODES > $D/run_$TF.out 2>&1 || echo "$(date +%H:%M) $TF run FAILED" >> $D/batch.log
  python3 $D/classify_tf.py $TF >> $D/batch.log 2>&1
  echo "$(date +%H:%M) $TF done" >> $D/batch.log
done
echo "$(date +%H:%M) BATCH END" >> $D/batch.log
