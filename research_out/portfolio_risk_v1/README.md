# PORTFOLIO_RISK_V1: portfolio-level risk rules on the 10-slot account

Seal `f4ae7bce3650ceaa` (sha256(spec.json)[:16]), sealed 2026-10-24, before any Phase B run. k = 4. This is research only. Nothing in the app, the Brain or `update_all.sh` was touched.

**Verdict: all four rules FAIL the pre-declared PASS rule.** The sector cap is the only one that looks promising. It raised CAGR and improved 2022, but it did not cut maximum drawdown by 5 pp.

## Files
| file | what |
|---|---|
| `build.py` | Freezes the candidate stream. It is a verbatim replica of `backend/portfolio_sim2.py` lines 21-53, plus the entry price, and it pulls DB daily closes. Output: `candidates.parquet`, `closes.parquet`, `build_meta.json` |
| `sim.py` | `simulate_original` is a verbatim copy of `portfolio_sim2.simulate`. `Sim.run` is the study engine. |
| `phase_a.py` → `phase_a.json`, `phase_a_corr_series.csv` | The reproduction and the descriptive measurements |
| `spec.json`, `seal.txt` | The pre-registration |
| `run.py <seal>` → `phase_b.json`, `runs.csv`, `run.log` | The sealed variants: 5 arms × 50 runs × 2 engines |
| `RESULT.json` | Everything above in one file |

## 1. Reproduction of the baseline

I re-ran the code on today's data, as of 2026-10-23. The registry now has 53 live long signal edges, and 51 of them fire. That gives 230,955 deduplicated candidates, about 177 a day, from 2021-08-11 to 2026-10-23. The median trade returns +1.56% and the median hold is 60 bars.

| slots | memory (2026-08-07) CAGR / maxDD | original code today CAGR / maxDD / Sharpe / 2022 / trades |
|---|---|---|
| 3 | +14.8% / −55.6% | +16.1% / −34.2% / 0.73 / −31.7% / 70 |
| 8 | +18.6% / −25.0% | +12.4% / −32.1% / 0.82 / −30.0% / 182 |
| 10 | +17.1% / −29.8% | **+10.5% / −30.3% / 0.77 / −28.6% / 227** |

**The memory numbers do not reproduce.** The original code runs as written, but the stream it reads has changed. The registry's live-edge set and medians are different, and there are 2.5 more months of bars. The stream from 2026-08-07 cannot be rebuilt, so I cannot say exactly which change moved the numbers. My engine with mark-to-market off matches `simulate_original` at 10 slots to the trade: same CAGR, same maxDD, 227 trades.

### Defects found in `portfolio_sim2.py`
1. **The mark-to-market term is always zero.** The code says v1 defect #2 is fixed, but it is not. For any open position, `frac = (i - (exit_i - max(1, exit_i - i))) / max(1, exit_i)` has a numerator of `i - i = 0`. I measured `max|MTM term| = 0` at 3, 8 and 10 slots. So the curve the code reports is booked (closed-trade) equity, and its maxDD and Sharpe are wrong. At 10 slots, real daily close mark-to-market gives maxDD **−34.2%** (booked −30.3%), Sharpe **0.52** (booked 0.77), and 2022 **−19.5%** (booked −28.6%). The booked curve also shifts losses into the year a trade closes. CAGR does not change, because it uses final equity.
2. **The "5 seeds" for `rule="best"` are identical runs.** That rule never uses the random generator, so the reported spread is zero by construction.
3. **Hidden path dependence.** Many candidates tie on (entry date, edge median), and there are only 10 slots. The code breaks those ties with a non-stable quicksort row order, which is arbitrary. Across 10 random tie-break seeds and 5 start offsets, the 10-slot baseline gives **CAGR +9.1% ± 4.7 (range −0.2% to +20.1%)** and **maxDD −34.9% ± 5.1 (range −51.4% to −26.6%)**. A single run therefore cannot separate configurations a few pp apart. That includes the old 8-vs-10-slot gap and probably the old "best vs random +13 pp" figure, which I did not re-test.
4. **Ordering differs from the live Brain.** The sim orders by edge median only. The live Brain sorts the core tier first; 37% of baseline trades were core tier.
5. **The slot sweep skips 10.** It runs [3, 5, 8, 12, 20, …]; 10 appears only in the selection-rule section.
6. **Minor issues.** A slot freed by an exit on day *d* is reused by an entry at the open of day *d*. The price frame drops rows below $3M dollar volume, so the path sim skips those sessions. My mark-to-market uses complete DB closes instead.

## 2. Phase A: what the baseline account actually looks like

These figures come from the primary engine (daily mark-to-market), 10 slots, original order, offset 0. The book is full: on average 10.0 positions open and about 97% gross exposure. Trades: 227, mean +2.74%, median +2.84%, 59% winners.

### Correlation of positions open at the same time
This is the mean pairwise correlation of trailing 60-day daily returns among open positions, sampled every 5th day (250 samples). The placebo is the same number of tickers drawn at random from that day's candidate fires (20 draws).

| | book | placebo (same-day fires) | pairs > 0.7 |
|---|---|---|---|
| all | 0.21 | 0.25 | 1.2% |
| 2022 | 0.34 | 0.38 | 3.0% |
| 2023 / 2024 / 2025 / 2026 | 0.22 / 0.18 / 0.18 / 0.11 | 0.25 / 0.23 / 0.25 / 0.14 | ≤1.8% |
| SPY ≥ EMA200 | 0.18 | 0.22 | 0.8% |
| SPY < EMA200 | 0.32 | 0.36 | 2.6% |

The book is not more correlated than a random draw of the same day's candidates; it is slightly less. Correlation is driven by the market regime: it roughly doubles in bear phases, and the placebo rises just as much. I also measured correlation during the hold itself (1,106 pairs open together for at least 20 sessions): mean 0.24, 2.8% of pairs above 0.7. Same-sector pairs averaged 0.32 and different-sector pairs 0.23.

### Sector concentration
At least 3 positions shared a sector on **74.5% of days**. The maximum was 7 positions in one sector, on 41 days, during the 2021-22 episode. The sectors that crowd most are Healthcare (372 days), Technology (226), Industrials (117) and Materials (101). In the table, a day's return is attributed to the book held at the prior close.

| days | n | annualized mean daily return | ann. vol |
|---|---|---|---|
| ≥ 3 in one sector | 973 | +9.3% | 26.7% |
| otherwise | 333 | +26.2% | 25.7% |
| ≥ 3, SPY < EMA200 | 264 | **−29.8%** | 36.5% |
| otherwise, SPY < EMA200 | 68 | −2.6% | 21.1% |
| ≥ 3, SPY ≥ EMA200 | 709 | +23.8% | 21.8% |
| otherwise, SPY ≥ EMA200 | 265 | +33.6% | 26.8% |

This is descriptive and confounded: the daily returns are autocorrelated, the episodes are few, and there is no confidence interval. Concentrated books did worse in both regimes, and the gap is largest in bear phases.

### The worst drawdowns (mark-to-market curve)
| peak → trough | depth | recovered | SPY | SPY<EMA200 | max same-sector | top sectors held | pair corr | trades closed (losers) |
|---|---|---|---|---|---|---|---|---|
| 2021-09-03 → 2022-11-09 | **−34.2%** | 2023-06-13 | −17.4% | 67% of days | 7 | Healthcare 20%, Materials 19%, Industrials 14% | 0.32 | 52 (31), mean −5.6% |
| 2025-02-19 → 2025-05-07 | −22.0% | 2026-01-08 | −8.4% | 69% | 5 | **Healthcare 45%**, Financials 24% | 0.28 | 7 (4), mean −9.9% |
| 2023-07-18 → 2023-10-27 | −18.5% | 2023-12-11 | −9.6% | 12% | 4 | Technology 29% | 0.16 | 12 (5) |
| 2026-01-28 → 2026-03-30 | −14.1% | 2026-05-05 | −9.1% | 16% | 3 | Financials 28% | 0.16 | 6 (1) |
| 2024-07-16 → 2024-08-07 | −10.5% | 2024-09-19 | −8.2% | 0% | 3 | Industrials 21% | 0.18 | 1 (1) |

The two deepest drawdowns are bear-regime episodes with heavy single-sector crowding. In both, the book fell about twice as much as SPY with a full 10 positions open. Correlation rose in them, but not to extreme levels: the highest sampled book correlation was 0.48, on 2022-07-26.

## 3. Phase B: the sealed variants

Each arm has 50 runs: 10 tie-break seeds (the original order plus seeds 1-9) × start offsets of 0, 15, 30, 45 and 60 days. Every variant run is paired with the baseline run that has the same seed and offset. The primary engine is daily mark-to-market. The pre-declared PASS rule:
- (a) maxDD improves by at least 5 pp,
- (b) CAGR falls by no more than 2 pp,
- (c) the 2022 return improves.

Each condition must hold on the mean paired change **and** in at least 40 of the 50 runs.

| arm | CAGR | maxDD | Sharpe | 2022 | trades |
|---|---|---|---|---|---|
| BASE | +9.1 ± 4.7 | −34.9 ± 5.1 | 0.48 | −22.7 | 206 |
| V1 sector cap 2 | +11.0 ± 5.3 | −33.0 ± 5.8 | 0.57 | −16.6 | 208 |
| V2 corr > 0.7 skip | +10.3 ± 5.1 | −35.9 ± 5.5 | 0.53 | −22.6 | 203 |
| V3 bear → 5 slots | +7.2 ± 4.6 | −32.5 ± 7.4 | 0.42 | −23.5 | 196 |
| V4 DD ≥ 15% → half size | +5.8 ± 4.5 | −28.9 ± 2.9 | 0.38 | −18.7 | 206 |

Paired change vs baseline, as the mean, with the number of runs (out of 50) meeting each criterion in brackets:

| arm | ΔmaxDD (need ≥ +5) | ΔCAGR (need ≥ −2) | Δ2022 (need > 0) | runs meeting all three | verdict |
|---|---|---|---|---|---|
| V1 sector cap | +1.96 [13] | **+1.88** [39] | **+6.05** [44] ✓ | 10 | **FAIL** (drawdown) |
| V2 corr filter | −1.01 [2] | +1.22 [41] ✓ | +0.03 [20] | 1 | **FAIL** |
| V3 regime exposure | +2.47 [20] | −1.92 [28] | −0.85 [24] | 16 | **FAIL** |
| V4 DD governor | **+6.06** [29] | −3.28 [14] | +3.97 [39] | 13 | **FAIL** (CAGR cost, consistency) |

- **V1, sector cap at 2.** It skipped about 52 candidates per run. It is the only rule that improved both return (+1.9 pp) and 2022 (+6.1 pp, better in 44 of 50 runs). The maxDD gain was +2 pp on average, and only 13 of 50 runs reached +5 pp. It fails as specified. Because 2022 improved consistently, it may be worth a fresh, separately sealed test; this study does not support adopting it.
- **V2, correlation filter.** It barely binds: about 15 skips per run, consistent with only 1.2% of open pairs exceeding 0.7. It had no effect on drawdown or on 2022. Pairwise correlation is not where this account's risk comes from.
- **V3, regime exposure.** It binds a lot (cap active on about 324 days per run). The result is noise around zero for drawdown and 2022, and it cost CAGR. Cutting new entries does not protect a book that is already full when the regime turns. 2022 was −23.5% vs −22.7%.
- **V4, drawdown governor.** It gives the largest drawdown gain (+6.1 pp mean; positive in all 50 runs, but at least 5 pp in only 29). The cost is 3.3 pp of CAGR, and CAGR fell in every run. It fails conditions (a) consistency and (b).

The secondary booked-equity engine, which is what `portfolio_sim2` actually measures, gives the same ordering: V1 has the best CAGR and 2022, and V4 has the shallowest drawdown. It is in `phase_b.json` and was not used for verdicts.

## Caveats
- **Small number of decisions.** About 200 trades per run in 5 years, over one bear market (2022) and one sharp correction (2025). Run-to-run spread from tie-breaking and start date alone is a CAGR SD of 4.7 pp. The deltas above are paired, but most variant effects are smaller than this noise. No p-values are claimed.
- **Equal weight, not risk sizing.** Each position gets booked equity / 10, and the book runs about 97% gross. The live Brain sizes by risk (max_total_risk_pct 0.10, max_pos_pct 0.12), which this sim does not model.
- **Mark-to-market is approximate.** My engine marks open positions to the DB close. The *exit* return still comes from the path sim, whose frame skips sub-$3M-dollar-volume sessions. The original's "linear MTM" was actually zero MTM (see defect 1).
- **Regime flag warm-up.** SPY in the DB (and in `data/etf_px.parquet`) begins in July 2021, so EMA200 is under-warmed until about mid-2022. 2021 shows 18% "bear" days, which is a warm-up artefact. 2022 shows 86% bear days, which is plausible. This affects V3 and the regime splits.
- **Sector data.** 10.8% of candidates have no sector ("Unknown"); they are never capped and are excluded from concentration counts.
- **Fixed rules.** Rules were fixed before running. No parameter was changed after seeing results, no combinations were tested, and k = 4.
