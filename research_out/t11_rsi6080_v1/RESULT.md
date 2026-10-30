# T11_RSI6080_V1 — RESULT · 0/3 (deciding first test STOP)

Sealed e38511f; one run (t11.py).
- Coverage of Book2-eligible bars with a shape-checked DB code: MINE 99.5 %, VERIFY 99.5 %, HOLDOUT 69 % (the production DB is not survivorship-free).
- Shape check passed on 97 % of joined bars.

**First test (MINE): STOP.** E (T11 @ RSI 60-80) A2 is +0.303 vs the zone's −0.169 → Δ +0.473 < +0.5. H1-H3 are therefore NULL by rule. Figures are on MINE ∪ VERIFY, n = 18,964, 3,281 days, 4,714 tickers.

| test | mean | MINE / VERIFY / HOLDOUT | block bound | years | verdict |
|---|---|---|---|---|---|
| H1 A2 | +0.26 | +0.30 / +0.22 / +0.12 | −0.03 | 12/18 | NULL |
| H2 vs T10 same zone | +0.17 | +0.49 / −0.12 / +0.06 | −0.12 | 13/18 | NULL |
| H3 A2r (shape) | +0.24 | +0.26 / +0.22 / −0.00 | −0.06 | 12/18 | NULL |

**Descriptive.**
- The median A2 is −0.66, so the mean is tail-driven.
- RSI bands, E A2 (MINE / VERIFY / HOLDOUT):

  | RSI | MINE | VERIFY | HOLDOUT |
  |---|---|---|---|
  | 60-70 | +0.19 | +0.08 | +0.18 |
  | 70-80 | +0.73 | +0.71 | −0.07 |
  | 80+ | +3.1 | +1.9 | +0.06 |

  - n at 80+ is 261 / 310 / 108. At 80+ the zone itself and T10 are also high (T10 +1.5 / +2.0), so that band is an RSI-zone effect.
  - The 70-80 lift is post-hoc, and it is negative on HOLDOUT, so it is not a finding.
- Price bands: $8-21 +0.69 · $21-89 +0.03 · ≥ $89 +0.62. There is nothing in the core band.
- Clustering: 77.5 % of events fall on days with ≥ 5 such bars (A2 +0.29 vs +0.15 on the other days).
- Z11 → T11 adjacency: n = 0. The TZ engine never emits T11 right after a Z bar; T11 always follows a T code. The old "Z11-T11" sequence is therefore non-adjacent.

**Reading.** T11 at RSI 60-80 is a HL pivot ×2-3 (TZ_RSI_ZONES_V1). As a next-open buy it earns about +0.25 pp, below the bar, and the new low adds nothing over T10 (VERIFY −0.12). This is the same law as Z2G_T5: pivot identification ≠ payoff.
