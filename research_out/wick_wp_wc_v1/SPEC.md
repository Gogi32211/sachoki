# WICK_WP_WC_V1 — sealed 2026-11-04 (Protocol v2.1)

**Question.** Do the Superchart WICK row's chips earn on 20 years of 1D bars?

**Features** (`features.py`, no outcomes): the app's own `wick_engine.compute_wick` (Pine 3112_2C defaults) per ticker on the
stitched frame → WP↑ / WP↓ / WC↑ / WC↓. Control breakouts bo_up / bo_dn = close beyond the combined high / low of a bar pair
1-3 bars back (WC geometry without the pattern). 🕯 W2 (`wick2.compute`) for description.

**Hypotheses (k = 4, α = 0.05/4 one-sided), 20-bar cooldown per ticker**
| | arm | side |
|---|---|---|
| H1 | WP↑ — upper wick dominant, then lower wick dominant | booster + |
| H2 | WC↑ — close above the pair's high within 1-3 bars of WP↑ | booster + |
| H3 | WP↓ — lower wick, then upper wick | veto − |
| H4 | WC↓ — close below the pair's low within 1-3 bars of WP↓ | veto − |

**Base.** A2. **WC control** PC = A2 − mean A2 of the same date's same-direction control breakouts (non-WC).

**First test.** side × MINE A2 < +0.25 → STOP; H2/H4 also STOP if side × MINE PC < 0.

**Bar.** verdict_v2 (≥ +0.5, block bound, MINE & VERIFY sign, ≥ 12/18 years, max year share ≤ 0.25, ≥ 200 days,
≥ 100 tickers; WEAK ≥ +0.3 & day bound); H2/H4 also side × PC ≥ +0.25 with MINE and VERIFY on the side, else
PATTERN_ADDS_NOTHING. HOLDOUT 2022-26 descriptive.
