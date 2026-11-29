#!/bin/zsh
# ROWS_A_HIST prod re-run with the lake warm-up (warm.py): stage builders s1 / s3 / s4 prod, then N0.3 prod years 2021-26,
# marks contract, N2.1 atoms, N6.1 row scores. One heavy step at a time; never while the nightly holds /tmp/sachoki_update.lock.
R=/Users/sachoki/Desktop/sachoki-desktop/research_out/rows_a_hist; P=/Users/sachoki/Desktop/sachoki-desktop/backend/.venv/bin/python
LOG=$R/chain_lake.log
w() { while [ -e /tmp/sachoki_update.lock ]; do sleep 60; done; }
cd /Users/sachoki/Desktop/sachoki-desktop/backend
echo "=== prod warm chain start $(date '+%F %T')" >> $LOG
for s in build.py build_s3.py build_s4.py; do
  w; nice -n 10 $P $R/$s prod > $R/${s%.py}_prod.out 2>&1; echo "$s prod rc=$? $(tail -1 $R/${s%.py}_prod.out | cut -c1-160)" >> $LOG
done
w; nice -n 10 $P -c "from analytics.n03_marks import build; build(years=list(range(2021, 2027)), eras=('prod',))" >> $LOG 2>&1
w; nice -n 10 $P -m analytics.n06_contract marks >> $LOG 2>&1; echo "marks contract rc=$?" >> $LOG
w; nice -n 10 $P -m analytics.n21_atoms 2>&1 | grep -v -e RuntimeWarning -e '^  emit' >> $LOG; echo "atoms rc=$?" >> $LOG
w; nice -n 10 $P -m analytics.n61_rowscore >> $LOG 2>&1; echo "rowscore rc=$?" >> $LOG
echo "=== prod warm chain end $(date '+%F %T')" >> $LOG
