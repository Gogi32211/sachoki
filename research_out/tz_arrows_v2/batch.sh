#!/bin/bash
# TZ_ARROWS_V2 batch (BATCH_RULE.md): one code at a time, one heavy job at a time, never during the nightly update.
cd /Users/sachoki/Desktop/sachoki-desktop
PY="taskpolicy -t 2 -l 2 backend/.venv/bin/python"; D=research_out/tz_arrows_v2
for C in "$@"; do
  while [ -e /tmp/sachoki_update.lock ] || pgrep -f "update_all.sh|orchestrator run|update_intraday_db" >/dev/null; do sleep 120; done
  echo "$(date +%H:%M) $C start" >> $D/batch.log
  $PY $D/run_auto.py $C > $D/run_${C}_auto.out 2>&1 || { echo "$(date +%H:%M) $C run_auto FAILED" >> $D/batch.log; continue; }
  TAG=auto
  if python3 -c "import json,sys;sys.exit(0 if json.load(open('$D/RESULT_${C}_auto.json'))['threshold'] is None else 1)"; then
    $PY $D/run_auto.py $C --thr 2.5 > $D/run_${C}_forced.out 2>&1 && TAG=forced
  fi
  $PY $D/check_rs.py $C $TAG > $D/check_rs_${C}.out 2>&1
  python3 $D/classify.py $C >> $D/batch.log 2>&1
  echo "$(date +%H:%M) $C done ($TAG)" >> $D/batch.log
done
echo "$(date +%H:%M) BATCH END" >> $D/batch.log
