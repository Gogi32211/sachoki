# LAYER_REGIME_V1 — is the layer divergence persistent, and does the winning camp keep winning?

Sealed 2026-10-23, seal `62e5a9e39b621d25`, k = 2. Code and output are in `research_out/layer_regime_v1/`.

**Setup.** Each LS layer is trained alone, plus one model on all 83 features (ALL), using only 2021-10..2023-12 data (horizon closes by 2023-12-31). They are scored out-of-sample on 2024-01..2026-07-20: 31 months, 609 days with a regime read.

## Verdict: 0 / 2

| test | mean pp/day (block CI) | 2024 / 2025 / 2026 | verdict |
|---|---|---|---|
| B1 follow the PHYS-vs-ATR regime sign | +0.55 [−0.10, +1.06] | +1.11 / +0.53 / −0.35 | NULL |
| B2 switch to the recently-best of {PHYS, ATR, ALL} | **−0.38 [−0.78, −0.09]** | −0.31 / −0.73 / +0.17 | NULL (switching *hurts*) |

## A. Divergence over 31 months (descriptive)

**Mean monthly spread and months > 0:**

| model | mean spread | months > 0 (of 31) |
|---|---:|---:|
| ATR | +0.94 | 22 |
| PHYS | +0.39 | 20 |
| VOL7 | +0.01 | 15 |
| UDN★V | +1.33 | 27 |
| L-VX | +1.48 | 28 |
| OVD | +0.06 | 16 |
| T/Z/L | +0.31 | 21 |
| **ALL** | **+2.05** | **26** |

**Pair correlations of monthly spreads:**

| pair | 31 months | 2024 | 2025 | 2026 (MINE models) | 2026 (≤2025 models) |
|---|---:|---:|---:|---:|---:|
| PHYS ~ ATR | **+0.42** | −0.13 | −0.06 | **+0.72** | −0.65 |
| ATR ~ VOL7 | +0.62 | +0.57 | −0.14 | +0.94 | |
| UDN ~ L-VX | +0.83 | | | | |
| TZL ~ L-VX | −0.24 | −0.50 | +0.31 | −0.98 | |

**Lag-1 monthly autocorrelation:** PHYS 0.01 · TZL −0.02 · ATR 0.33 · L-VX 0.37 · UDN 0.56 · ALL 0.31 · PHYS−ATR 0.05.

## What it says

- **The 2026 anti-phase is not a market law.** The physics↔ATR divergence in LS_LAYER_MONTHS (−0.65) came from models trained through 2025. With 2021-23-trained models the same 2026 months show +0.72, and over 31 months the two layers mostly move *together* (+0.42).
- **Which way a layer "works" in a month depends on the training window as much as on the market.** The 2021-23 physics model was +2.4 / +4.5 in May / Jun 2026, where the ≤2025 one was −5.6 / −4.0.
- **There is no physics momentum.** Its lag-1 autocorrelation is 0.01. Only UDN★V (0.56) and L-VX (0.37) persist a little.
- **Regime switching costs money** (B2 −0.38/day). Picking last month's winner lags the turns.
- **Side fact (not a test).** The **2021-23-trained ALL model was positive OOS in 26 of 31 months (+2.05 mean)**, about +1.1 over its ATR baseline. That matches the original research. The production LS, trained through 2026-07, inverted in its first clean window. In 2026 alone the 2021-23 ALL model averaged ≈ +0.85 against ATR ≈ +0.95, so there was no increment in 2026 either.

## Consequence

No regime layer. The divergence stays descriptive. LS is unchanged unless the user decides otherwise.
