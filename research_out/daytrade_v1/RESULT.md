# DAYTRADE_V1 — 0/3 (seal 1a7efcfd2207cf7a, run 2026-12-23) · H1 STOP · H2 STOP · H3 NULL
Net % per trading day, costs 5 bp/side (stop fill 10 bp), SPY/QQQ 1 bp. MINE 2022-24, VERIFY 2025-01..2026-12-22 decides.

| | MINE net | VERIFY net | VERIFY bound | VERIFY − control (bound) | gross M / V | win % M / V | trades | verdict |
|---|---|---|---|---|---|---|---|---|
| H1 opening-range breakout | −0.103 | −0.091 | −0.176 | +0.021 (−0.048) | +0.040 / +0.052 | 11 / 12 | 9,691 | STOP |
| H2 VWAP pullback | −0.150 | −0.053 | −0.221 | +0.071 (−0.088) | −0.019 / +0.077 | 27 / 32 | 1,122 | STOP |
| H3 SPY/QQQ noise band | +0.028 | −0.000 | −0.064 | +0.029 (−0.035) | +0.057 / +0.029 | 42 / 37 | 2,160 | NULL |

Account 2022-01-24..2026-12-22, no leverage, $10k: H1 6,421 · H2 9,568 · H3 13,966 (CAGR 7.1 %, max DD −10.6 %, corr with SPY −0.01) · SPY price only 16,636 (10.9 %, −22.8 %).

- H1: 88 % of trades hit the 0.10-ATR stop; the small gross gain is smaller than the cost.
- **Ambiguity found after the run (disclosed).** The sealed code averages only the ETFs that hold a position that day; the rule text says "half each".
  Counting a flat ETF as 0 (posthoc_h3.py): MINE +0.054 (bound +0.014), VERIFY +0.019 (bound −0.043), −0.054 without the best 10 days.
  That would read at best WEAK, never SUPPORTED. The sealed verdict stays NULL. The account line uses half each.
- Post-hoc: QQQ alone MINE +0.079 (bound +0.024), VERIFY +0.057 (bound −0.033), all five years positive, but −0.048 without its best 10 days. Not evidence; only a forward test could use it.
- 2022 delisted coverage is about half (SPEC.md); it can only flatter H1/H2, which failed anyway.
