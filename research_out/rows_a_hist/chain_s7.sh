#!/bin/zsh
# group B: s7 hist → N0.3 hist 2004-21 → N0.6 marks → N2.1 → N6.1 → ROW_SCORE3 freeze v3 + 2022-26 check
R=/Users/sachoki/Desktop/sachoki-desktop/research_out/rows_a_hist; S=/Users/sachoki/Desktop/sachoki-desktop/research_out/row_score3
P=/Users/sachoki/Desktop/sachoki-desktop/backend/.venv/bin/python; LOG=$R/chain_lake.log
w() { while [ -e /tmp/sachoki_update.lock ]; do sleep 60; done; }
echo "=== s7 chain start $(date '+%F %T')" >> $LOG
w; nice -n 10 $P $R/build_s7.py hist > $R/build_s7.out 2>&1; echo "s7 rc=$?" >> $LOG
cd /Users/sachoki/Desktop/sachoki-desktop/backend
w; nice -n 10 $P -u -c "from analytics.n03_marks import build; build(years=list(range(2004, 2022)), eras=('hist',))" 2>&1 | grep --line-buffered -v "%▕" >> $LOG
w; nice -n 10 $P -m analytics.n06_contract marks >> $LOG 2>&1; echo "marks contract rc=$?" >> $LOG
w; nice -n 10 $P -m analytics.n21_atoms 2>&1 | grep -v -e RuntimeWarning -e '^  emit' -e "%▕" >> $LOG; echo "atoms rc=$?" >> $LOG
echo "=== s7 chain lake end $(date '+%F %T')" >> $LOG
cd $S; nice -n 10 $P freeze_v2.py --out v3 > freeze_v3.out 2>&1; echo "freeze rc=$?" >> freeze_v3.out
nice -n 10 $P check_any.py data_scores_freeze_v3.npz check_v3.json > check_v3.out 2>&1; echo "check rc=$?" >> check_v3.out
