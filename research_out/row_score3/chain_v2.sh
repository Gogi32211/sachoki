#!/bin/zsh
# after rows_a_hist/chain_s5.sh: re-freeze A/B/C points on every row with 20-year history (freeze_v2.py), then the 2022-26 check.
H=/Users/sachoki/Desktop/sachoki-desktop/research_out/row_score3; P=/Users/sachoki/Desktop/sachoki-desktop/backend/.venv/bin/python
while pgrep -f "rows_a_hist/chain_s5.sh" >/dev/null; do sleep 30; done
while [ -e /tmp/sachoki_update.lock ]; do sleep 60; done
cd $H; nice -n 10 $P freeze_v2.py > freeze_v2.out 2>&1; echo "freeze rc=$?" >> freeze_v2.out
nice -n 10 $P check_any.py data_scores_freeze_v2.npz check_v2.json > check_v2.out 2>&1; echo "check rc=$?" >> check_v2.out
