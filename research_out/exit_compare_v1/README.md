# EXIT_COMPARE_V1 — live structural stop (L) vs Book 15 % stop (B)

Seal `d2957b12d633d7fc` (sha256(spec.json)[:16], asserted by run.py against argv and seal.txt; spec committed in
0871d3d before any computation). Run: `nice -n 15 backend/.venv/bin/python research_out/exit_compare_v1/run.py d2957b12d633d7fc`
(about 50 s). Files: `run.py` (pipeline), `account.py` (account engine), `RESULT.json`, `runs.csv` (300 account runs),
`trades.parquet` (141,327 paired trades), `run.log` (includes the 3 printed spot checks).

## Question
The live Brain exits on a tight STRUCTURAL stop. Every validated number in the book used the research Book exit, a 15 %
hard stop. Take the same fires and the same pullback entry. Which exit gives better trades, and which gives a better
ACCOUNT under the Brain's own sizing and envelope?

## Design (as sealed)
- **Fires.** `brain.expectation.fires()` Edge-board fire-days, restricted to `setup_codes()` live setups. One candidate per
  fire-day, attributed to the first matching setup with core tier first and registry order inside a tier. Liquid filter on
  the fire bar (close ≥ 5, close·avg_vol_20d ≥ 3e6, finite ATR%). Russell reconstitution days excluded. Fire dates
  2021-10-04 .. 2026-07-20.
- **Entry (both exits).** PULLBACK: buy the close of the first bar q in D+1..D+5 with low ≤ low[D] and a green close,
  plus 15 bp. A fill that closes at or below the STRUCTURAL stop is no trade, and this applies to both exits.
- **L.** Structural stop `max(min(swing15·0.995, P·0.96), P·0.85)`. **B.** Entry × 0.85. Both use the same trail
  clip(12·ATR%[q], 15 %, 60 %), 60 bars, gap-aware exits and 15 bp out. Kernel: `brain_sim(mode=0, gap_aware=True, cost=0.0015)`.
  L passes `stop_in=NaN`. B passes `stop_in = entry_L·0.85`, a second pass over the same fills (asserted identical).
- **Tests (k = 3, 98.33 % intervals).** X1 is the paired per-trade mean (ret_B − ret_L), with a day-clustered bootstrap
  over entry days (2000 draws, seed 20261026). X2 is an account under the Brain envelope. X3 is an account with 10
  equal-weight slots. X2 and X3 each use 50 paired runs (10 tie-break seeds × offsets 0/5/10/15/20 sessions).
  Rule for X2/X3: B is BETTER if Sharpe(B) > Sharpe(L) in ≥ 40/50 runs AND the median paired maxDD change is ≥ −5 pp.
  L BETTER is the mirror case.

## Sanity
| item | value |
|---|---|
| live-setup fire-days in window | 277,573 |
| after liquid + recon filter (n fires) | 272,913 |
| resolved / filled | 272,894 / 158,395 |
| **fill rate** | **58.0 %** |
| fills closing at/below structural stop (no trade, both exits) | 17,067 (10.8 % of fills) |
| filled but no return (filled on the ticker's last bar) | 1 |
| **n trades (L = B, asserted)** | **141,327** on 1,204 entry days |
| account calendar | 1,266 sessions, 2021-10-05 .. 2026-10-20, no thin sessions |

**Spot checks.** Three random trades are printed bar by bar in run.log (FITB 2022-04-18, MDLZ 2023-01-18,
QRVO 2026-07-09). A plain-Python walker re-derived the structural stop, the pullback fill and both exits by hand. It
matched the kernel exactly on those 3 trades and on 500 more random trades (asserted). Examples:
- FITB. L stopped at 37.51 after 4 bars (−3.63 %). B rode on and stopped at 32.98 after 46 bars (−15.28 %).
- MDLZ. Both exits reached the 60-bar time exit at 70.50 (+9.77 %).
- QRVO. L stopped the next day (−1.99 %). The fill closed only 1.7 % above the stop. B was still open at +36.5 % when
  the ticker's data ended on 2026-10-02.

## X1 — per-trade paired difference (ret_B − ret_L, % per trade)
| slice | n | days | mean Δ | 98.33 % CI | excludes 0 |
|---|---|---|---|---|---|
| **ALL** | 141,327 | 1,204 | **+1.41** | **[+0.86, +1.99]** | **yes → B better per trade** |
| 2021 (Q4) | 5,181 | 62 | −1.43 | [−2.85, −0.35] | yes (L) |
| 2022 | 31,453 | 249 | +0.53 | [−0.38, +1.44] | no |
| 2023 | 30,294 | 250 | +2.90 | [+1.53, +4.30] | yes |
| 2024 | 26,566 | 252 | +1.34 | [+0.74, +1.94] | yes |
| 2025 | 30,961 | 250 | +0.71 | [−0.85, +2.42] | no |
| 2026 (to Jul) | 16,872 | 141 | +2.67 | [+1.68, +3.63] | yes |
| MINE (≤ 2023) | 66,928 | 561 | +1.45 | [+0.63, +2.32] | yes |
| VERIFY (2024 →) | 74,399 | 643 | +1.38 | [+0.65, +2.25] | yes |

Per-trade means are L +0.45 % [−0.07, +0.97] and B +1.86 % [+0.94, +2.78]. Years and halves are descriptive only.

## X2 — account under the Brain envelope (DECIDING test)
| metric (median of 50) | L | B |
|---|---|---|
| CAGR % | −3.73 | −3.40 |
| maxDD % (daily MTM) | −22.39 | −21.15 |
| Sharpe | −0.605 | −0.531 |
| 2022 return % | −15.61 | −15.59 |
| mean gross exposure | 9.2 % | 9.9 % |
| trades | 83 | 68 |

Paired results: Sharpe(B) > Sharpe(L) in **29/50** runs (L > B in 21). The median ΔSharpe is +0.06. The median ΔmaxDD
(B − L) is **+1.32 pp**. B has the higher CAGR in 34/50 runs. **Rule → NO CLEAR DIFFERENCE** (29 < 40).

**Read this with the freeze in mind.** The 15 % drawdown halt froze most X2 accounts for good. The last entry fell
before 2023 in **45/50 L runs and 35/50 B runs** (median last entry: L 2022-04-28, B 2022-06-13). The halt then skipped
about 120–130k candidates per run. After that, equity is flat because a halted account with no open positions can
never recover its booked drawdown. X2 therefore mostly measures late 2021 to 2022 and then a flat line.

## X3 — 10 equal-weight slots (no risk sizing, no throttle)
| metric (median of 50) | L | B |
|---|---|---|
| CAGR % | −0.64 | +2.22 |
| maxDD % | −38.85 | −33.93 |
| Sharpe | 0.063 | 0.210 |
| 2022 return % | −22.46 | −20.11 |
| mean gross exposure | 97.4 % | 97.5 % |
| trades | 543 | 254 |

Paired results: Sharpe(B) > Sharpe(L) in **27/50** runs. The median ΔSharpe is +0.10 and the median ΔmaxDD is
+5.52 pp (better for B). B has the better maxDD in 34/50 runs. **Rule → NO CLEAR DIFFERENCE**.

## Verdict (spec)
**NO_CLEAR_DIFFERENCE.** Neither exit is better in X2, so there is no change and the status quo stays. Per trade (X1),
B is better by +1.41 pp per trade, CI [+0.86, +1.99]. The edge is present in both halves, and every full year except
2022 and 2025 excludes 0. That per-trade edge does not show up as a ≥ 40/50 Sharpe dominance in either account
geometry. Per the spec, only X2 maps to the live book.

## Descriptive
**Exit anatomy (all 141,327 trades)**
| | L (structural) | B (15 %) |
|---|---|---|
| mean / median ret % | +0.45 / −3.52 | +1.86 / +0.10 |
| win rate | 22.6 % | 50.2 % |
| stop-out share | **75.8 %** | 30.4 % |
| trail share | 0.04 % | 0.25 % |
| time (60-bar) share | 24.1 % | 69.2 % |
| data-end (censored) share | 0.06 % | 0.11 % |
| median / mean hold (bars) | 11 / 23.5 | 60 / 50.0 |
| R: median [p25, p75] | −1.07 [−1.12, −1.02] | +0.01 [−1.02, +0.77] |
| aggregate R (mean ret / mean stop distance) | 0.10 | 0.12 |

The L stop distance from entry has a median of 4.0 % (IQR 2.8–5.2 %). Only 1.1 % of L stops sit at the 15 % floor.
The two exits leave on the same bar in 26.6 % of trades, and the returns are identical in 24.7 %. The mean R for L is
not meaningful (1.2e10), because some fills sit a hair above the stop and the stop distance is close to 0.

**Per setup (≥ 200 trades; Δ = B − L, 98.33 % day-clustered CI, descriptive)**
| setup | tier | n | mean L | mean B | Δ | CI |
|---|---|---|---|---|---|---|
| rtb_base | core | 39,052 | −0.08 | +0.79 | +0.87 | [+0.27, +1.49] |
| qz_capit | core | 30,277 | +0.09 | +1.32 | +1.23 | [+0.52, +1.92] |
| coil_floor | core | 19,541 | +1.22 | +3.55 | +2.33 | [+1.51, +3.14] |
| highbase15 | core | 10,784 | +0.54 | +1.82 | +1.28 | [+0.78, +1.83] |
| h1dr_chip | watch | 7,548 | +0.76 | +2.70 | +1.93 | [+1.19, +2.63] |
| g3_gap | core | 7,538 | +1.00 | +4.04 | +3.04 | [+1.48, +5.10] |
| zrt_l46 | core | 4,427 | −0.12 | +1.00 | +1.12 | [+0.48, +1.79] |
| d_l1_reversal | core | 3,798 | +0.90 | +1.80 | +0.90 | [+0.30, +1.49] |
| confluence_p | watch | 3,782 | +1.54 | +3.11 | +1.57 | [+0.79, +2.30] |
| h1bottom | core | 3,117 | +0.09 | +0.74 | +0.64 | [−0.50, +1.74] |
| washout_iv | watch | 2,153 | −0.38 | −0.14 | +0.24 | [−1.03, +1.54] |
| t3_rs_dip | watch | 1,754 | +0.51 | +2.76 | +2.24 | [+1.15, +3.27] |
| stopvol_confirm | core | 1,207 | −0.19 | +1.32 | +1.51 | [+0.64, +2.48] |
| engulf_absorb_rev | watch | 1,063 | +1.53 | +2.98 | +1.45 | [+0.37, +2.59] |
| g3rl | core | 772 | +0.11 | +2.75 | +2.64 | [+0.48, +5.70] |
| washout | core | 692 | −3.52 | −6.12 | **−2.60** | [−4.12, −1.00] |
| t1_rs_dip | watch | 669 | +0.53 | +2.86 | +2.33 | [+0.93, +3.83] |
| z1gcrown | watch | 574 | +8.35 | +9.21 | +0.86 | [−0.32, +3.92] |
| g3g3rl | core | 511 | +4.21 | +6.50 | +2.28 | [+0.70, +4.89] |
| z11t11 | core | 352 | +3.87 | +7.05 | +3.18 | [+0.11, +5.82] |
| washout_vs | core | 257 | −0.32 | +0.46 | +0.78 | [−1.53, +3.11] |
| l43triple | core | 254 | +0.46 | +6.27 | +5.81 | [−0.07, +13.16] |
| seq20 | watch | 224 | +5.30 | +4.88 | −0.41 | [−1.83, +1.06] |

**Price bands (band of the fire-bar close)**
| band | n | mean L | mean B | Δ [CI] | stop-out L / B |
|---|---|---|---|---|---|
| $5-21 | 20,046 | +0.36 | +1.38 | +1.02 [+0.29, +1.77] | 78.1 % / 39.4 % |
| $21-89 | 84,414 | +0.49 | +1.95 | +1.46 [+0.92, +2.05] | 76.0 % / 30.8 % |
| $89+ | 36,867 | +0.42 | +1.92 | +1.50 [+0.95, +2.07] | 74.1 % / 24.6 % |

**X2 without the drawdown throttle (descriptive, 50 paired runs)**
| metric (median) | L | B |
|---|---|---|
| CAGR % | −4.18 | +0.84 |
| maxDD % | −39.02 | −24.73 |
| Sharpe | −0.087 | 0.129 |
| 2022 % | −22.93 | −14.46 |
| mean gross | 86.0 % | 62.4 % |
| trades | 404 | 241 |

Without the throttle, Sharpe(B) > Sharpe(L) in 34/50 runs, and B has the better maxDD in 48/50 runs (median
+15.1 pp). This is still below the 40/50 bar, and it is not a sealed test. The geometry differs between the exits. L
positions mostly hit the 12 % position cap, so gross exposure binds (about 9.7k gross skips per run). B positions
(about 6.7 % each) hit the 10 % open-risk cap first.

## Implementation choices (spec silent or ambiguous; most literal reading taken)
1. **Fires source.** `fires(rebuild=False)` returned `research_out/udn_confirm_v1/edge_fires.parquet` (max 2026-10-22).
   It was called with no `db_max` so it could never trigger a rebuild, which would write `data/brain_edge_fires.parquet`
   outside this folder.
2. **Attribution.** Codes match as whole tokens (the `fire_index` semantics). The priority order is core-tier setups in
   `setup_codes()` (registry) order, then all other tiers in registry order.
3. **Window and data ends.** The window is set by fire date only. 518 fires lack 66 bars of data after D (delisted or
   stopped tickers). They are kept. Their trades close at the last available close (kernel `why=4`: 0.06 % of L trades,
   0.11 % of B trades). One fill on a ticker's final bar has no return and is dropped from both exits.
4. **Exit bar.** In mode 0 the kernel loop starts at q+1 and `i` counts bars, so the exit bar is **q + hold**. This also
   holds for the time exit (i = 60) and for data-end. It was verified by the hand walker on 503 trades.
5. **Account equity.** I followed `brain/journal.py` `account_state`: "current equity" = booked (realized) equity. It is
   the base for risk sizing, the 12 % cap and every envelope cap. The throttle's drawdown is booked equity measured
   from its booked peak, which is the value live feeds to `portfolio_check`. Open risk and position value are the
   values recorded at entry. MTM is used only for the reported curve and metrics (maxDD, Sharpe, CAGR, 2022). Shares
   are continuous (no integer rounding). The account is in units with a start value of 1.0.
6. **Envelope application.** Shares = 1 % × equity / (E − stop), then capped so position ≤ 12 % of equity, then ×
   the throttle multiplier. A candidate that does not FULLY fit the open-risk ≤ 10 %, gross ≤ 90 % (min of 100 % gross
   and the 10 % cash reserve) or sector ≤ 40 % caps is skipped. This copies the live `run_universe` behaviour ("no full
   slot → skip, another may fit"). Throttle 0.0 = no new trades. The spec lists only part of `sizing.py`, so these were
   not applied: watch ×0.5, high-vol ×0.75, losing-streak cuts, min R:R, the ADV cap, regime/gate multipliers.
7. **Sectors.** An empty or missing entry in `sector_map.json` goes into one shared "Unknown" bucket.
8. **Day and order.** A candidate's day is its fill (entry) day. Exits on a session are booked before that session's
   entries at the close. Order within a day: core first, then a seeded random tie-break. Seeds are 20261026 … 20261035.
   Offsets are counted in sessions from the first fill day (2021-10-05). The calendar ends at the last exit
   (2026-10-20). L and B share seeds, offsets and order (paired).
9. **X3.** Slot size = booked equity / 10, at most 10 open positions. One position per ticker and the sector ≤ 40 % cap
   are kept. Dropped: the risk-sizing geometry (open-risk cap, 12 % cap), the gross/cash cap and the throttle. A 90 %
   gross cap would allow only 9 of the "10 slots".
10. **Metrics.** Sharpe = daily MTM pct-change from the start session × √252. The 2022 return = MTM at the last 2022
    session / MTM at the last 2021 session. Mean gross = mean of daily market value / MTM equity. ΔmaxDD = maxDD_B −
    maxDD_L in pp; maxDD is negative, so a positive Δ means B is better.
11. **Slices.** X1 years and halves use the entry (fill) date. Price bands use the close of the fire bar D.
12. **R view.** Per exit, R = ret / its own stop distance in % (L: (E − stop_L)/E; B: 15). L's mean R is unstable
    because stop distances can be close to 0, so medians, the IQR and aggregate R are reported.

## Caveats and findings
- **The X2 verdict is mostly the 2022 freeze.** The spec's 15 % halt with booked-equity drawdown stopped trading for
  good in most runs. This is a property of the envelope, not of either exit.
- **Live allocator bug (not modelled; spec followed).** `brain/live.py` `run_universe` skips any candidate with
  `allowed_fraction < 1`. The throttle sets `frac = min(1, rooms, dd_mult)`, so at ≥ 5 % drawdown every candidate is
  skipped. The live Brain therefore halts new entries at 5 % drawdown, not at 15 %, and the ×0.75/×0.50 sizes never
  happen. Live sizing also uses the fixed `capital=10_000` in `SizingConfig`/`PortfolioConfig`, not current equity.
- **Chip-collapse matching gap (affects the fire set, not the L-vs-B pairing).** `edge_replay._collapse_codes` merges
  WSH / WSH🔎 / WSH💥 into one token (e.g. "WSH🔎💥"), and drops 🎯3 when 🎯4 fires and L43 when L43🔇 fires.
  Whole-token matching (`fire_index`, and live `code2col`) then misses some fires:
  - 22,671 in-window fire-days carry "WSH🔎💥", which matches no setup. Only 5,117 of them entered the trade set,
    through another setup's code.
  - The bare `WSH` setup ("washout") only sees bars without either qualifier.
  The same gap likely affects `data/brain_expectations.json` and live washout matching. This is unverified beyond the
  token counts.
- Gates, regime multipliers, the Opus decider and one-bar-late fires are not modelled (same scope as
  `brain/expectation.py`).
- L's 75.8 % stop-out rate comes from the geometry. The pullback fill undercuts low[D], so its close sits a median of
  only 4 % above a stop that is itself anchored near that low.
