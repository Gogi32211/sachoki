#!/bin/zsh
# after the n03 EXTRA-name fix: N0.3 hist 2004-21 → marks contract → N2.1 → N6.1 → ROW_SCORE3 freeze v2 + 2022-26 check.
R=/Users/sachoki/Desktop/sachoki-desktop/research_out/rows_a_hist; S=/Users/sachoki/Desktop/sachoki-desktop/research_out/row_score3
P=/Users/sachoki/Desktop/sachoki-desktop/backend/.venv/bin/python; LOG=$R/chain_lake.log
w() { while [ -e /tmp/sachoki_update.lock ]; do sleep 60; done; }
cd /Users/sachoki/Desktop/sachoki-desktop/backend
echo "=== hist fix chain start $(date '+%F %T')" >> $LOG
w; nice -n 10 $P -c "from analytics.n03_marks import build; build(years=list(range(2004, 2022)), eras=('hist',))" 2>&1 | grep -v "%▕" >> $LOG
w; nice -n 10 $P -m analytics.n06_contract marks >> $LOG 2>&1; echo "marks contract rc=$?" >> $LOG
w; nice -n 10 $P -m analytics.n21_atoms 2>&1 | grep -v -e RuntimeWarning -e '^  emit' -e "%▕" >> $LOG; echo "atoms rc=$?" >> $LOG
w; nice -n 10 $P -m analytics.n61_rowscore >> $LOG 2>&1; echo "rowscore rc=$?" >> $LOG
echo "=== hist fix chain end $(date '+%F %T')" >> $LOG
cd $S; nice -n 10 $P freeze_v2.py > freeze_v2.out 2>&1; echo "freeze rc=$?" >> freeze_v2.out
nice -n 10 $P check_any.py data_scores_freeze_v2.npz check_v2.json > check_v2.out 2>&1; echo "check rc=$?" >> check_v2.out
