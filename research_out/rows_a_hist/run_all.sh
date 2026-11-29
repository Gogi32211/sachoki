#!/bin/zsh
# FURIE (s3) + stage 4 for both eras, then the lake chain (chain_lake.sh) — one heavy step at a time.
cd /Users/sachoki/Desktop/sachoki-desktop
R=research_out/rows_a_hist; P=backend/.venv/bin/python
w() { while [ -e /tmp/sachoki_update.lock ]; do sleep 60; done; }
for st in "build_s3.py hist" "build_s3.py prod" "build_s4.py hist" "build_s4.py prod"; do
  w; set -- ${=st}; nice -n 10 $P $R/$1 $2 > $R/${1%.py}_$2.out 2>&1; echo "$st rc=$? $(tail -1 $R/${1%.py}_$2.out | cut -c1-160)" >> $R/chain_lake.log
done
$R/chain_lake.sh
