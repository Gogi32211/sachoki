#!/bin/zsh
# structural_knn_v1 under PROTOCOL_V3 without the 60-min cap (user 2026-11-08 "structural_knn calke gaushvi") — waits for the
# v3 re-run to finish (one heavy job at a time), runs in the APFS clone, then restores any tracked original it touched.
cd /Users/sachoki/Desktop/sachoki-desktop
while [ ! -f research_out/v3_rerun/DONE ]; do sleep 120; done
# 1) EDGE 20-year v3 table (light; user "v3-is mere EDGE 20 wlis cxrili gaakete")
caffeinate -i backend/.venv/bin/python research_out/v3_reread/edge20.py > research_out/v3_reread/edge20.out 2>&1
touch research_out/v3_reread/EDGE20_DONE
# 2) structural_knn without the 60-min cap
pre=$(git status --porcelain --untracked-files=no research_out | sort)
D=research_out/structural_knn_v1__v3
rm -f $D/RESULT*.json $D/card.json
echo "start $(date '+%m-%d %H:%M')" > $D/v3_full.out
PROTOCOL_V3=1 caffeinate -i backend/.venv/bin/python $D/run.py 8478fc6cb015d6c8 >> $D/v3_full.out 2>&1
echo "exit $? $(date '+%m-%d %H:%M')" >> $D/v3_full.out
post=$(git status --porcelain --untracked-files=no research_out | sort)
leak=$(comm -13 <(echo "$pre") <(echo "$post") | cut -c4-)
[ -n "$leak" ] && git checkout -- ${=leak} && echo "restored: $leak" >> $D/v3_full.out
touch $D/V3_FULL_DONE
