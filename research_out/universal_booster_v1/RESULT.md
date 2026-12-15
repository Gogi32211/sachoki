# UNIVERSAL_BOOSTER_V1 — RESULT: 0/9 STOP (seal 6961fecda745378e)

Every booster stopped at the MINE first test (share of setups ≥ 60 % AND median Δ ≥ +0.25). H9 also stopped, and in the opposite direction from the claim.

**How to read the tables.**
- Δ_s is the per-setup contrast: residual market excess with the booster on − off, inside the same setup and day, in pp.
- "share" is the share of eligible setups with Δ > 0.
- "pooled" is the pooled Δ over all pairs.

| | MINE share / median / pooled | VERIFY share / median / pooled | HOLDOUT share / median / pooled | verdict |
|---|---|---|---|---|
| B1 two-level RS | 0.47 / −0.02 / −0.02 | 0.38 / −0.24 / −0.08 | 0.30 / −0.61 / −0.26 | STOP |
| B2 ≤15 % off 52w high | 0.60 / +0.10 / +0.01 | 0.64 / +0.10 / +0.18 | 0.53 / +0.03 / +0.44 | STOP |
| B3 EMA200 rising | 0.64 / +0.17 / +0.03 | 0.58 / +0.22 / +0.33 | 0.70 / +0.37 / +0.38 | STOP |
| B4 held base | 0.63 / +0.22 / +0.09 | 0.43 / −0.17 / −0.09 | 0.55 / +0.53 / +0.27 | STOP |
| B5 30m dual reclaim | 0.54 / +0.03 / −0.01 | 0.62 / +0.20 / +0.08 | 0.68 / +0.10 / −0.01 | STOP |
| B6 💥15m peak ≥ 4 | 0.59 / +0.13 / +0.00 | 0.41 / −0.07 / −0.09 | 0.41 / −0.21 / −0.09 | STOP |
| B7 strong close | 0.43 / −0.04 / −0.02 | 0.40 / −0.09 / −0.07 | 0.47 / −0.01 / −0.03 | STOP |
| B8 SPY↑ + breadth | 0.32 / −0.13 / −0.05 | 0.81 / +0.35 / +0.40 | 0.40 / −0.40 / −0.28 | STOP |
| C1 RS age ≥ 21 (control) | 0.84 / +0.41 / +0.20 | 0.52 / +0.02 / +0.02 | 0.61 / +0.27 / +0.47 | — |
| C2 1H 🕐DR (control) | 0.81 / +0.34 / +0.14 | 0.45 / −0.03 / −0.04 | 0.89 / +0.60 / +0.45 | — |
| H9 rough − smooth Hurst | −0.20 (B1 −0.67, B2 −0.61, B3 −0.41) | — | — | STOP |

**Notes.**
- **Controls.** Both controls are strong on MINE (84 % / 81 % of setups improved) and on HOLDOUT, but ≈ 0 on VERIFY 2013-21, inside setup × day. The well-known universal boosters are therefore era-dependent in this within-setup framing. The harness is not broken (`harness_suspect` False).
- **H9 is reversed.** In 2004-12 the boosters helped more on smooth paths (high Hurst), not rough ones. The prior came from a 2021-26 note and does not hold 2004-12.
- **Step 0 (no outcome).** Only ATR% is a stock trait (year-to-year ρ 0.83). Hurst (0.10) and autocorrelation (0.09) are phases, and the tail measure is weak (0.30). The "a" coefficient is a state, not a stock type.
- **Post-hoc, not a finding.** B3 (EMA200 rising) is the only booster on the claimed side in all three windows: median +0.17 / +0.22 / +0.37, share 64 / 58 / 70 %. It missed the MINE median gate by 0.08. It is a candidate for a new sealed or forward test only.
- **B8 (market regime)** flips sign by era (−0.13 / +0.35 / −0.40). This is the known regime-timing null.
- **Plain % (2004-21, close of t)** is in RESULT.json → descriptive.plain_pct_2004_21. For example, 20 d after a fire: C2 on +1.00 % vs off +0.63 %; B3 on +0.74 % vs off +0.54 %.
