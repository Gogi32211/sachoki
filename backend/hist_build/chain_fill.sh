#!/bin/zsh
# FILL chain (2026-12-26, user "ki, sheavse aklebuli nishnebi"): every daily row of the symbols the app DB lacks, 2021-07 … 2025-12, with the
# 20-year builders in HIST_ERA=fill mode. One heavy step at a time, never while the nightly holds its lock. A step that finished leaves
# data/fill/.done_<step>; a failed step stops the chain. Usage: hist_build/chain_fill.sh [step …]   (default: all, in order)
cd /Users/sachoki/Desktop/sachoki-desktop/backend; P=$PWD/.venv/bin/python; R=${PWD:h}; D=$R/data/fill; T=$R/research_out
export HIST_ERA=fill VECLIB_MAXIMUM_THREADS=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 PYTHONUNBUFFERED=1
DB=/Volumes/QUANT_RESEARCH/source_data/fill_1d/studio_analytics_fill.duckdb
mkdir -p $D $T/cooccur_v3/data_extra/table_parts_fill
do_step() { case $1 in
  index) $P hist_build/fill_index.py ;;
  src) $P hist_build/fill_intraday.py --workers ${W:-3} ;;
  intra) $P hist_intraday_features.py all --workers 6 ;;
  scores) local pids=() rc=0; for k in 0 1 2 3 4 5; do SCORE_SHARD=$k/6 $P backfill_scores.py compute --db $DB --out $D/score_hist_part$k.parquet --one-per-date & pids+=$!; done; for p in $pids; do wait $p || rc=1; done; return $rc ;;
  edges) $P hist_build/edge_codes_hist.py && $P hist_build/fill_keys.py edges ;;
  vol7|pv_multi|shape_ctx|vol_echo|lbal|anatomy) $P hist_build/run_store.py $1 ;;
  v4) $P v4_history_build.py --hist ;;
  rowseq) $P hist_build/run_turn_rowseq.py 0 2 && $P hist_build/run_turn_rowseq.py 1 2 ;;
  vbz) $P $T/cooccur_v3/build_vbz_turnw.py fill ;;
  conf) $P $T/conf_hist_v1/build.py --fill && $P $T/rows_a_hist/build_s6.py ;;
  table) $P $T/cooccur_v3/build_table_marks.py --hist ;;
  s1) $P $T/rows_a_hist/build.py hist ;;
  s2|s3|s4|s5|s7) $P $T/rows_a_hist/build_$1.py hist ;;
  *) echo "unknown step $1"; return 2 ;;
esac }
steps=($@); [ ${#steps} -eq 0 ] && steps=(src index intra scores edges anatomy vol7 pv_multi shape_ctx vol_echo lbal v4 rowseq vbz conf table s1 s2 s3 s4 s5 s7)
for s in $steps; do
  [ -e $D/.done_$s ] && { echo "$s already done"; continue; }
  while [ -e /tmp/sachoki_update.lock -o -e $D/.hold ]; do sleep 20; done        # .hold = pause between steps (e.g. for a backend restart)
  t=$SECONDS; do_step $s > $D/build_$s.log 2>&1; rc=$?
  echo "$(date '+%H:%M') $s rc=$rc $((SECONDS-t))s | $(grep -v -e Warning -e INFO $D/build_$s.log | tail -1 | cut -c1-220)"
  [ $rc -eq 0 ] || exit 1
  touch $D/.done_$s
done
echo "chain end"
