# VOLUME_CLOCK_V1 — is volume the market's clock? (descriptive, 2026-12-12)
User: "ki, chaatare Clark-is shemowmeba da orive gaakete" (after the chart-allegory talk: volume = clock, not acceleration).
Script: clark_check.py → clark_check.out / clark_check.json. No outcome, no edge claim: this describes how returns are distributed.

## Method
- Per bar: r = log return; q = V / V̄, where V̄ = mean of the previous 50 bars (causal).
- z = (r / q^α) / RMS of the previous 60 bars. α = 0 is calendar time; α = 0.5 is Clark's clock (variance ∝ volume).
- 1D: lake, liquid only (close ≥ 3, $vol ≥ 1M), |r| > 0.4 dropped (seams).
- 1H: bars_from_1m 2022-26, 800 random symbols, within-day bars only; V̄ = the same bin over the previous 20 days.

## Result
| | α 0 (calendar) | α 0.25 | α 0.5 (Clark) | α 0.75 | α 1 |
|---|---|---|---|---|---|
| 1D 2004-21 excess kurtosis | 14.10 | 4.77 | 2.42 | **2.03** | 2.57 |
| 1D 2022-26 | 13.93 | 5.19 | 2.49 | **1.92** | 2.41 |
| 1H 2022-26 | 6.06 | **2.54** | 3.58 | 7.94 | 15.32 |

- 1D 2004-21: P(|z|>3) falls from 2.00 to 0.97 % (normal 0.27 %); P(|z|>4) falls from 0.876 to 0.225 % (normal 0.006 %).
- Every price band shows it (<21: 14.4 → 2.9 · 21-89: 13.9 → 2.1 · ≥89: 13.2 → 1.8).
- Spearman of |r| with the same bar's q is 0.23; with the previous bar's q, 0.07. The clock is measured at the close and is hardly forecastable.
- **Daily:** volume IS the clock (optimum α 0.5-0.75). Tails remain (news jumps).
- **Intraday:** the clock is weaker (α ≈ 0.25). Auctions and blocks make volume a noisy clock.

## Built
- Chart panel "⏱ დრო": frontend/src/components/MarketTimeChart.jsx, toggled in CodeCandleChart.
  - Candle width = V / V̄ (intraday √).
  - ±1σ / ±2σ cone in market time from a clickable anchor.
  - VSA colours: absorption, easy move, climax.
- Georgian textbook (Claude Doc): https://claude.ai/artifact/KqW4TGKq7Bnizo1rNGNFYS
- Open, untested: does a cone exit in market time predict anything beyond calendar z? That needs a sealed study (5-line plan first).
