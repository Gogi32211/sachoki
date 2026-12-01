# X200_DISCRIMINATORS_V1 — DESCRIPTIVE mining (2026-12-01)

Which app signals separate good from bad EMA200 cross-ups (X200, 267,641 events) and P89 bars (open < EMA89 < close, 361,543), full
eligible universe 2004-26, h20 market-excess. 8,080 atoms with 2004+ history × {on t, t-5..t} + dense P:/C: values.
REPLICATED = |Δ| ≥ 0.5 with the same sign in 2004-12, 2013-21 and 2022-26 (n ≥ 150 per era). Chance level from 3 within-era shuffles:

| | tested | replicated | shuffled (×3) |
|---|---|---|---|
| X200 | 4,598 | 63 | 13 / 17 / 11 |
| P89 | 4,889 | 156 | 15 / 14 / 15 |

So roughly 1 in 4 (X200) / 1 in 10 (P89) replicated items is chance — read themes, not single tokens. After removing near-universal
atoms (share > 50 %: their "without" group is a coverage gap) and aliases:

**DOWN — the cross / P89 comes with extension or climax** (Δ per era):
- X200: ATR top quintile −1.32/−0.95/−1.38 (17 % of crosses) · 20-day return top quintile −0.74/−1.06/−0.81 (22 %) · far above EMA50
  (P:e50 = 4) −0.51/−1.31/−1.33 · old v2 BUY on the cross −0.56/−0.60/−0.51 (19 %) · v2 HOT −1.67/−1.22/−1.64 · Wyckoff buying
  climax (🏛 TR BC) −0.56/−0.52/−0.63 (8 %) · VOL7 M0·σ2 −0.65/−1.46/−3.04.
- P89: RSI > 70 −2.05/−3.13/−5.31 · CCI ≥ 200 −1.20/−2.21/−2.77 · PHYS K2U −1.86/−4.46/−5.64 · VOL7 M6 / VB2 (volume climax)
  −1.4/−2.0/−4..−8 · 10× volume spike −3.1/−6.3/−16 · 🏛 BC −1.44/−1.23/−1.82 · ROCKET −1.32/−2.06/−1.38.

**UP — the cross / P89 comes out of a base / absorption** (smaller samples, 0.3-2.4 % of events):
- X200: EDGE lead-in-lag (v4:lead_lag / lead_g3) +1.31/+0.70/+0.72 · Wyckoff range phase D (🏛 D BASE↑#2, D#1?) +0.7…+3.3 ·
  uf_edge_t3rs +0.62/+0.57/+1.14 · uf_dr_z2g +0.53/+1.13/+0.66 · PHYS AD★A +0.57/+0.91/+0.52.
- P89: Atomic edge (uf_edge_atm) +0.71/+0.51/+0.78 · uf_dr_z2g +0.58/+0.78/+1.32 · lead_lag +0.52/+0.77/+1.09 · Wyckoff phase C A#2? and
  TR D ~↑L +0.6…+1.8.
- Fourier (〰 FURIE) tokens appear on both sides with tiny n — the family is a closed null; treat as noise.

Mining result, not a verdict: the clean candidate rule is a compact EXTENSION VETO on X200/P89 (ATR q5 / ret20 q5 / far above EMA50 /
RSI > 70 / CCI ≥ 200 / volume climax) — needs a sealed test.

## As a SHORT? (ext_short.py, descriptive) — short next open, +15 % hard stop, cover close t+20, cost 30 bp + 3 %/yr GC borrow

| net short % | 2004-12 | 2013-21 | 2022-26 | median | win % | stop hit |
|---|---|---|---|---|---|---|
| random short | −0.93 | −1.00 | −0.62 | −1.0…−1.4 | 42-45 | 15-19 % |
| X200 + ≥ 3 extension marks | −0.90 | +0.41 | +0.42 | −0.7…−1.4 | 43-47 | 22-28 % |
| P89 + RSI > 70 | +0.76 | +1.20 | +1.77 | −0.8…−1.7 | 46 | 17-35 % |
| P89 + ≥ 3 extension marks | +0.25 | +1.74 | +2.79 | −0.8…−2.4 | 45-48 | 28-39 % |

Mean positive (first short signal positive in all three eras) but MEDIAN NEGATIVE everywhere, win < 50 %, 1 in 3 hits the 15 % stop in
2022-26 → a tail bet on a few collapses; with hard-to-borrow costs (extended small caps, 20 %+/yr) most of it goes. ~1,000 events/era.
