#!/bin/zsh
# ROWS_A_HIST stage 5 (📶 / 📶W / V5 / P/D / 523 swing chips, hist era) → N0.3 hist years 2004-21 → marks contract → N2.1 → N6.1.
# Waits for chain_prod.sh; one heavy step at a time; never while the nightly holds /tmp/sachoki_update.lock.
R=/Users/sachoki/Desktop/sachoki-desktop/research_out/rows_a_hist; P=/Users/sachoki/Desktop/sachoki-desktop/backend/.venv/bin/python
LOG=$R/chain_lake.log
w() { while [ -e /tmp/sachoki_update.lock ]; do sleep 60; done; }
while pgrep -f "rows_a_hist/chain_prod.sh" >/dev/null; do sleep 30; done
cd /Users/sachoki/Desktop/sachoki-desktop/backend
echo "=== s5 chain start $(date '+%F %T')" >> $LOG
w; nice -n 10 $P $R/build_s5.py hist > $R/build_s5_hist.out 2>&1; echo "build_s5.py hist rc=$? $(tail -1 $R/build_s5_hist.out | cut -c1-200)" >> $LOG
w; nice -n 10 $P -c "from analytics.n03_marks import build; build(years=list(range(2004, 2022)), eras=('hist',))" >> $LOG 2>&1
w; nice -n 10 $P -m analytics.n06_contract marks >> $LOG 2>&1; echo "marks contract rc=$?" >> $LOG
w; nice -n 10 $P -m analytics.n21_atoms 2>&1 | grep -v -e RuntimeWarning -e '^  emit' >> $LOG; echo "atoms rc=$?" >> $LOG
w; nice -n 10 $P -m analytics.n61_rowscore >> $LOG 2>&1; echo "rowscore rc=$?" >> $LOG
echo "=== s5 chain end $(date '+%F %T')" >> $LOG
