# P89_P34_RECLAIM_V1 — 0/2 NULL (seal 20fd49f8b4e53085)

First test: (a) overlap with EMA34_89 H2/H3 first bars 5.2 % → new event; (b) VERIFY H1 +0.27, 1,595 days → passed. Store agreement 1.000.

| test (liquid-500) | VERIFY mean | median | drop-top-3 | block bound | day bound | years | day-mean | MINE (seen) | HOLDOUT | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1 vs all bars (day × band × ATR-q × ret60-q) | +0.27 | 0.00 | +0.21 | −0.18 | −0.14 | 6/9 | −0.02 | +0.49 | +0.20 | NULL |
| H2 vs P34 without a prior P89 | +0.34 | 0.00 | +0.24 | −0.32 | −0.33 | 4/9 | +0.32 | +0.63 | −0.23 | NULL |

Full universe H1 VERIFY +0.07 (MINE +0.35). Median 0.00 = ties from identical Book exits (hard-stop −15 % on the same day), checked.
H2 caveat: day-level cells in liquid-500 leave one control bar in 52 % of cells and drop 53 % of events → underpowered.

POST-HOC (descriptive, not decisions):
- In zone (store zone ≥ 0): MINE +0.91 (bb +0.28), VERIFY +0.76 (bb +0.09, median +0.57, 7/9), HOLDOUT +0.54 (bb −0.72, 3/5);
  out of zone VERIFY +0.04 → with trend-matched cells the effect lives INSIDE zones (step-2 out-of-zone +0.56 was momentum).
- Fresh P89 (1-3 bars before): VERIFY +0.58 (day bound +0.05, median +0.23, 7/9); 4-10 bars −0.18.
- Bands: 21-89 VERIFY +0.44 (8/9); <$21 HOLDOUT +8.9 n 116 = tail.
Both post-hoc cells were chosen after the read → only a forward test can confirm them.
