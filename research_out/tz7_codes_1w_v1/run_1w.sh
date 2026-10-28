#!/bin/bash
# 1W atlas chain: waits for the 1m download and the 1D equal-pivot job (one heavy job at a time), then
# weekly features (stitched 1D → 1W, production code) → windows → export → L layers → equal pivots
cd /Users/sachoki/Desktop/sachoki-desktop
while kill -0 71481 2>/dev/null; do sleep 120; done
sleep 60
while pgrep -f "write_windows.py|export_eq.py" >/dev/null; do sleep 60; done
PY=backend/.venv/bin/python; W=research_out/tz7_codes_1w_v1
echo "start $(date)"
(cd backend && ../$PY hist_weekly_features.py all --workers 4) > $W/weekly_features.out 2>&1 || { echo "weekly features FAILED"; tail -5 $W/weekly_features.out; exit 1; }
tail -3 $W/weekly_features.out
$PY $W/build.py > $W/build.out 2>&1 || { echo "build FAILED"; tail -5 $W/build.out; exit 1; }
tail -1 $W/build.out
(cd $W && ../../$PY export.py) > $W/export.out 2>&1 || { echo "export FAILED"; tail -5 $W/export.out; exit 1; }
tail -1 $W/export.out
$PY research_out/tz7_codes_1h_v1/export_L.py 1W > $W/export_L.out 2>&1 || { echo "export_L FAILED"; tail -5 $W/export_L.out; exit 1; }
$PY research_out/tz7_codes_1h_v1/export_eq.py 1W > $W/export_eq.out 2>&1 || { echo "export_eq FAILED"; tail -5 $W/export_eq.out; exit 1; }
tail -1 $W/export_eq.out; echo "done $(date)"
