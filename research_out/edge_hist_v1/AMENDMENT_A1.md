# EDGE_HIST_V1 — amendment A1 (data quality), 2026-10-26, before the corrected read

The first run (seal 17fafe40b292e1d1, run.out kept) showed 🎬StopVol-Confirm at +19.9 pp with median +0.33: a single bad
print (ASEI 2007-08-09 open $0.01 on a ~$62 stock) produced a +356,184 % "trade". 1,069 of 25.2 M hist bars (461 at
close ≥ $8) are such prints (production DB: 581 / 246 — same source, separate audit).

Rule (fixed before re-reading any setup result, applied to setups AND controls in hbook.py): a bar is a bad print when
open < 0.5·min(prev close, close) or open > 2·max(prev close, close), or low < 0.5·min(…), or high > 2·max(…); an event
is not eligible if bars t..t+61 contain one. Everything else in spec.json is unchanged; the verdict is the re-run.
