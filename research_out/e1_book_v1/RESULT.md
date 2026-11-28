# E1_BOOK_V1 — 2/2 SUPPORTED by the sealed rule: H1 OVERLAY · H2 SLEEVE (with strong caveats)

**Seal:** 952b0ae573c84b61

**Design.** Every E1 event gets a 2.5 % position, max 40 open, Book exit. Medians over 50 paths. Each cell is Sharpe (paths with Sharpe > SPY) · CAGR · maxDD.

| arm (open positions) | MINE 2004-12 | VERIFY 2013-21 | HOLDOUT 2022-26 |
|---|---|---|---|
| **E1_OVERLAY** (34) | **0.271** (49/50) · 3.6 % · −56 % | **0.957** (50/50) · 17.3 % · −38 % | 0.159 (0/50) · 1.2 % · −30 % |
| **E1_SLEEVE** (34) | **0.372** (50/50) · 4.7 % · −35 % | **0.957** (50/50) · 14.8 % · −27 % | 0.100 (0/50) · 0.2 % · −34 % |
| SPY | 0.236 · 2.8 % · −56 % | 0.878 · 14.0 % · −34 % | 0.561 · 8.7 % · −25 % |
| PLACEBO overlay / sleeve | 0.207 / 0.236 | 0.476 / 0.394 | −0.03 / −0.11 |
| SHOCK overlay / sleeve | 0.104 / −0.082 | 0.592 / 0.342 | −0.27 / −0.54 |
| E1_OVERLAY 1.5 % (66 max) | 0.299 (50/50) | 0.856 (10/50) | 0.149 |
| E1_OVERLAY 5 % (20 max) | 0.216 (16/50) | 0.861 (20/50) | 0.209 |

## What is real

- The E1 account is far above the random-candidate placebo and the report-less shocks in every window. The information content of earnings is real, and buying many small E1 positions converts the right tail into account returns.

## Caveats

- **2022-26 fails badly** (0/50 paths, Sharpe 0.16 vs SPY 0.56, CAGR 1.2 vs 8.7). E1 per event had already compressed to +0.41 in 2024-26. The edge may be decaying.
- **The out-of-sample window (MINE) margin is small for OVERLAY** (0.27 vs 0.24). SLEEVE's MINE advantage is mostly a smaller 2008 drawdown (−20 % vs −38 %).
- **VERIFY 2013-21 is E1's discovery period**, so it is in-sample for the events.
- **The size is a peak, not a plateau.** 1.5 % fails VERIFY (10/50) and 5 % fails both windows (16/50, 20/50). Only the sealed 2.5 % passes.

## Next step

Nothing changes. The honest next step is a forward paper book; a live change would need the user's ✅.

## Follow-up: why 2022-26 failed (why_2022.py, descriptive)

Per-year table: why_2022.csv. Per-period means:

| | SPY / yr | placebo book / yr | E1 overlay book / yr | E1 book − placebo | E1 per-event M (mean) |
|---|---|---|---|---|---|
| 2004-12 | +4.4 | +2.2 | +4.7 | +2.5 | +0.91 |
| 2013-21 | +15.0 | +8.0 | +18.3 | +10.3 | +1.30 |
| 2022-26 | +9.9 | **−1.4** | +2.4 | +3.8 | +0.93 |

### Read

- **The E1 edge over the average stock did not vanish.**
  - Per-event mean M is +0.93 in 2022-26, the same as 2004-12.
  - The E1 book still beats the random book by +3.8 pp a year.
- **The account lost to SPY because the average stock lost.** A random-candidate book with the same exits made −1.4 %/yr while SPY made +9.9 %. In 2023-24 SPY returned +24 % / +23 % while the average Book-exit trade made +0.8 % (the mega-cap index era). A stock-picking book of small names cannot keep up when the index is carried by its largest members.
- **Warning: the tail is getting thinner.** The per-event median M fell to −3.5 (2022), −4.5 (2025) and −7.9 (2026 YTD), against about −1 earlier. The mean is held up by fewer and larger winners, so the edge is more fragile.
- **Caveat on EW:** the equal-weight column in why_2022.csv is a daily-rebalanced mean over the lake universe. It is upward-biased (rebalancing / bounce; the 2022+ lake universe is the prod list), so it is not used for the conclusion.

## ⚠️ Erratum (2026-11-29, after the run): benchmark and prior art

### What was wrong

1. **SPY was price-only (no dividends).** E1_ACCOUNT_V1 (2026-10-30, seal 7e33e82) used SPY total return. Recomputed with SPY total return (Massive dividends, research_out/e1_account_v1/data/spy_div.parquet):

   | window | SPY Sharpe, price → total return | SPY CAGR, price → total return |
   |---|---|---|
   | MINE | 0.235 → 0.327 | 2.8 → 4.8 % |
   | VERIFY | 0.893 → 1.012 | 14.3 → 16.5 % |

2. **Against SPY total return the rule fails:**

   | arm | MINE paths with Sharpe > SPY TR | VERIFY paths with Sharpe > SPY TR | CAGR vs SPY TR |
   |---|---|---|---|
   | E1_OVERLAY | 0/50 | 0/50 | below SPY TR in MINE; 17.3 vs 16.5 in VERIFY |
   | E1_SLEEVE | 47/50 (via the 2008 drawdown) | 0/50 | below SPY TR in both windows |

   **Corrected verdict: H1 NULL, H2 NULL.** The E1 book does not beat SPY once dividends are counted.
   - Caveat: the E1 positions' own dividends are also missing; they are small for these names but non-zero.
   - The overlay's SPY sleeve also lacks dividends (~15 % of capital).
3. **The honesty block omitted E1_ACCOUNT_V1**, which had already found E1 accounts failing against SPY total return on 2013-26:
   - hedged trade −0.70;
   - K = 10 account 10.3 % vs SPY 14.8 %;
   - every-E1 sleeve 8.7 %, DD −53 %.

### Consequences

- **What stands:** the E1 book ≫ random and report-less candidates.
- **What does not:** the claim that it beats SPY.
- **Forward read:** E1_BOOK_FWD (sealed on SPY price) must also be read against SPY total return before any decision.
