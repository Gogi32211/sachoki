# ZONE_P34_TZL — descriptive, MINE 2004-12 (store: research_out/zone_pcross_store)
In-zone P34 / P89 crosses × TZL candle forms → zone exit side P(UP) and Book60 M, cell = year × $vol-q × ATR-q × price band × position
decile (`describe_bandcell.out`, ZONE_P34_TZL_MINE_bandcell.json; the first run without band in the cell = describe.out — its band <21
"edge" was the band itself).
- First test (a): in-zone P89 also P34 40-42 % → separate axes. (b) liquid-500 passes only through P34→P89 ≤ 10 bars; full universe STOP.
- P34 alone (k = 1/2/3+, P34-only): P(UP) +0.0..+0.9 pp, M +0.1..+0.4 with negative median → nothing.
- P34→P89 ≤ 10 bars: liquid-500 P(UP) +2.65 [0.8, 4.5] 8/9, but M +0.08 (median −0.80); full universe +0.97 [−0.2, 2.1].
- P89 without a P34 in the prior 10 bars sits lower in the box (pos 0.49) and has P(UP) −0.9.
- TZL: best single row P34 with T1G (liquid-500) P(UP) +2.75 [0.3, 5.4], M +0.82 [0.10, 1.51] median −0.35 — one of ~60 rows, full
  universe +1.93 / M +0.35 → selection-level, not a finding. No group meets the 'interesting' bar (≥ +3 pp, CI > 0, ≥ 7/9, M ≥ +0.19, median > 0).
2013-26 untouched.

## Step 2 — P89 → P34 (user 2026-11-22), MINE 2004-12, band-matched cells (`describe_seq2.out`, `seq2_outzone.out`)
P89 → P34 = P34 bar, no P89 that bar, a P89 1-10 bars earlier (= reclaim EMA34 after a fresh EMA89 cross).
- In zone, liquid-500: M +0.73 [0.30, 1.16], median +0.09, drop-top-3 +0.64, 8/9 — the only group with money; P(UP) only +1.1 (ns).
- Same pattern OUT of zones: liquid-500 +0.56 [0.11, 0.98]; full universe out +0.37 [0.14, 0.60] > in +0.21 → NOT a zone effect,
  a general pullback-reclaim pattern (all bars: liquid +0.62 [0.29, 0.97] 8/9, median −0.39; full +0.30 [0.13, 0.50] 8/9, median −1.37).
- P34 → P89 (reverse order) is negative everywhere outside zones (liquid −0.45, full −0.25, 1-2/9 years).
- Fresh P89 (1-3 bars before) > 4-10 bars (liquid +0.87 vs +0.61; full +0.47 vs +0.01).
Post-hoc (≈ 12 groups looked at). 2013-26 untouched → sealable as a general (not zone) signal.

## Composition — P34 analog of PCROSS_TZL (no outcomes, 2004-26, `composition.py` → P34_TZL_COMPOSITION.json)
Which TZ / L / prior-bar code is the P34 candle by its order k inside a zone (store k34, rows from Z0), lift vs every P34 bar.
- Same structural shift as P89: k = 1 is a gap candle (T2G 1.10-1.16×, T1G 1.08-1.11×, T3/T5 1.1-1.2×), from k = 2 on non-gap
  T4 / T1 (1.1×), T6 (1.0 → 1.3× at 4+), T10/T11 (≈ 0 at k = 1 → 1.3-1.65× at 4+); T2G falls to 0.77×.
- L34 rises with k (0.95-0.98 → 1.22-1.27×), L25 0.64 → 1.2×; L3 slightly falls (1.05 → 0.93-0.95).
- Prior bar: k = 1 follows a red / gap-down day (Z2G 1.20×, Z2 1.22×, Z6 1.31×); later k follow Z1 / Z4 / Z9 / T9 / T3 (1.1-1.3×),
  less T2G before (0.68-0.87×) = 'red day, then a non-gap reclaim of EMA34' — the same range rhythm as P89.
- P34 on the same bar as P89 grows with k: 11 % → 25-27 %. Box position ≈ 0.61-0.62 at every k (P89 0.63-0.64).
- AMD 2026: one in-zone P34 (04-02, = P89 #4, T6 · L12, prior T2G). Composition only — money was measured in describe*.out (≈ 0).
