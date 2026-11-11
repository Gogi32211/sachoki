# XIBLI_FATIGUE_V1 — RESULT: 0/3 (all three first-test STOP)   seal ebb04c90af681549

Contrasts are inside the same cell (year × price band × ATR% quintile × tests stratum). M = Book60 minus same-day market (pp).

| test | MINE 2004-12 | VERIFY 2013-21 | HOLDOUT 2022-26 | 2004-21 pooled | verdict |
|---|---|---|---|---|---|
| H1 high-D − low-D (veto, wants ≤ −0.19) | +0.06 → STOP | +0.13 | −0.54 | +0.10 (6/18 on the veto side) | NULL |
| H2 break share high − low (wants ≥ +3 pp) | −0.3 pp → STOP | +2.1 | −2.0 | +1.0 pp, bound −2.0 | NULL |
| H3 ≥ 3 tests & low D vs market | −0.12 → STOP | −0.35 | −0.02 | bound −0.77, 7/18 | NULL |

- **Fatigue damage adds nothing once volatility is matched.** At the same number of tests and the same ATR quintile a heavily
  "damaged" level holds and pays the same as a lightly touched one.
- **Measurement caveat (found in the descriptive grid):** raw, D terciles look strongly ordered the OPPOSITE way (low D: M −1.0..−1.5,
  break 37-53 %; high D: M +0.15..+0.6, break 24-31 %), but D is mostly inverse volatility — Spearman(D, ATR%) −0.66; median ATR% of
  the low-D tercile 8.9 vs 2.4 in the high-D one. The 3 % zone is in price %, the depth is in ATR, so a calm stock's every touch looks
  "deep". The ATR-matched contrast (the sealed test) removes it → nothing left.
- All retest events (Zone-Retest-style, ≥ 2 visits): M +0.16 / +0.24 / +0.27 — a small positive base, under the bar in MINE.
