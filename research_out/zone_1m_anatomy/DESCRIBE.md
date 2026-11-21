# ZONE_1M_ANATOMY — descriptive: does the 1m tape inside a daily zone tell the breakout side? (2026-11-21, not sealed)

**Answer: no, beyond where price already sits in the box.** 1m features add 0.000 AUC (full) / −0.005 (liquid-500).

Zones (zones.py): 20-bar box with height ≤ 3.5 × ATR, closes inside it for the next 10 sessions (W), label = first close
beyond the box ± 0.5 ATR within 60 sessions. Read ONLY 2004-01..2012-09 (MINE); 2013-26 labels untouched (kept for a seal).
Every feature demeaned within year × $-vol quintile × ATR quintile × position tercile. No returns read.
AMD parity: zone formed 2026-03-04, measured 03-18, box 188.22-219.65, broke UP 04-08 (= the chart box).

| | liquid-500 (point-in-time top-500 $vol) | full Book21 universe |
|---|---|---|
| zones UP / DOWN | 3,401 / 2,762 (P(UP) 55 %) | 16,105 / 13,204 (55 %) |
| AUC cell (year·$vol·ATR·pos) | 0.651 | 0.679 |
| + daily features | 0.669 | 0.693 |
| + daily + 1m | 0.664 | 0.693 |

Matched UP − DOWN, effect size d (|d| < 0.1 for every feature):
- position inside its tercile (pos_tm) d +0.09, ladder q1→q5 −8.4 → +8.3 pp: location is the only real signal (mechanical: closer edge breaks first).
- time near the bottom / top (bmin/tmin) d −0.07 / +0.05 — also location.
- up-minute volume share (upv) d +0.04, 9/9 years, q5−q1 +3.8 pp (full) but +2.3 pp liquid-500 — small, consistent.
- first-hour return d +0.04; 30-min bounce after a bottom touch d +0.04; weaker top rejection d +0.03 — tiny.
- AMD story items NOT confirmed: close vs VWAP d −0.02 (liquid-500 −0.07, backwards), last hour d −0.03 (liquid −0.08, backwards),
  rising lows d +0.03, volume drying (rv) 0.00, 1m spikes 0.00, intraday vol −0.02.

Caveat: W = the first 10 sessions after formation (causal). AMD's tells came in the LAST weeks before the break; measuring
"just before the break" conditions on the future. A causal rolling version (every day inside a zone → next break side) is the
open extension.
