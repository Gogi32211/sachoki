#!/bin/zsh
# ROWS_A_HIST → lake: after the stage builders finish, refresh prod TABLE parts (N0.2), rebuild N0.3 marks for the hist years
# (2004-21) and every prod year (2021-26), the marks contract, N2.1 atoms and N6.1 row scores. One heavy step at a time; never
# while the nightly update holds /tmp/sachoki_update.lock.
cd /Users/sachoki/Desktop/sachoki-desktop/backend
LOG=/Users/sachoki/Desktop/sachoki-desktop/research_out/rows_a_hist/chain_lake.log
w() { while [ -e /tmp/sachoki_update.lock ]; do sleep 60; done; }
while pgrep -f "rows_a_hist/build" >/dev/null; do sleep 30; done
echo "=== chain start $(date '+%F %T')" >> $LOG
w; nice -n 10 .venv/bin/python -m analytics.n02_table >> $LOG 2>&1
w; nice -n 10 .venv/bin/python -c "from analytics.n03_marks import build; build(years=list(range(2004, 2022)), eras=('hist',))" >> $LOG 2>&1
w; nice -n 10 .venv/bin/python -c "from analytics.n03_marks import build; build(years=list(range(2021, 2027)), eras=('prod',))" >> $LOG 2>&1
w; nice -n 10 .venv/bin/python -m analytics.n06_contract marks >> $LOG 2>&1; echo "marks contract rc=$?" >> $LOG
w; nice -n 10 .venv/bin/python -m analytics.n21_atoms >> $LOG 2>&1; echo "atoms rc=$?" >> $LOG
w; nice -n 10 .venv/bin/python -m analytics.n61_rowscore >> $LOG 2>&1; echo "rowscore rc=$?" >> $LOG
echo "=== chain end $(date '+%F %T')" >> $LOG
