# BRAIN_ACCOUNT_WATERFALL_V1 — why is the Brain's account ≈ 0 when per-trade results are positive?

Diagnostic study (2026-10-24, user-approved plan). No PASS/FAIL, no parameter search, nothing in the Brain or app changed.
Run: `nice -n 10 backend/.venv/bin/python research_out/brain_account_waterfall_v1/run.py` (about 100 s).
Files: `run.py` (pipeline), `account2.py` (account engine = a copy of `exit_compare_v1/account.py` with a few switches,
listed in its docstring), `RESULT.json`, `runs.csv` (650 account runs), `run.log`.

## Method in one paragraph
I started from the per-trade validated setup and changed ONE thing per step toward the live Brain. Each step is an
account run over the same calendar: 1,269 sessions, 2021-10-05 .. 2026-10-23, with fires dated 2021-10-04 .. 2026-07-20.
Each step has 50 paired runs (tie-break seeds 20261026..35 × start offsets 0/5/10/15/20 sessions), as in EXIT_COMPARE_V1.
Tables show medians over the 50 runs. "Δ" is the paired median change vs the previous step, matched on (seed, offset).
"taken" means the trades the account actually entered (mean per trade, median over runs). "all" means every candidate
of that step. **adj** = raw return − the ATR-matched control mean (`udn_confirm_v1` Book: every-40th-bar controls,
Book exit, cell = date × price band × ATR quintile, 96 % coverage). The control mean is "what the market and the ATR cell
gave on that date".

## Reproduction (exact)
On the EXIT_COMPARE calendar (2021-10-05..2026-10-20), the trade set is identical to `exit_compare_v1/trades.parquet`
(141,327 trades, asserted). These steps match `exit_compare_v1/runs.csv` run for run (max |diff| < 1e-14 on CAGR,
maxDD and Sharpe; trades identical):
S3 = X3 B, S4 = X3 L, S5 = X2_nothrottle L, and S6_old = X2 L. S6 reproduces the figures in commit 35f5a59's message:
CAGR −1.66, Sharpe −0.018, maxDD −33.56, trades 1,422.5 (message: −1.7 / −0.02 / −33.6 / 1,422). The main table below
uses the 3-day-longer common calendar, so its CAGR values differ in the 3rd decimal. Hand checks: SPY CAGR 11.78 % and
2022 −19.48 % re-derived from the raw closes. The all-candidate means of S3/S4 (+1.86 / +0.45) equal EXIT_COMPARE's
per-trade B/L means.

## Waterfall
| step | change | CAGR % | Sharpe | maxDD % | gross | trades | taken raw / adj | all raw / adj (day-wtd raw) | Δ CAGR · ΔSharpe (Sharpe↑ runs) |
|---|---|---|---|---|---|---|---|---|---|
| S1 | all 635k Edge fires · next-open · Book exit (15 % stop, ATR×12 trail, 60 b) · 10 eq slots · random order | +0.44 | 0.126 | −36.2 | 97 % | 258 | +0.40 / +0.26 | +1.05 / +0.37 (+0.52) | — |
| S2 | live setups only (272,907), core first | +2.78 | 0.235 | −36.9 | 97 % | 258 | +0.83 / +0.66 | +1.91 / +0.55 (+0.70) | **+2.12** · +0.10 (32/50) |
| S3 | PULLBACK entry + no trade if fill ≤ structural stop (141,327) | +2.21 | 0.210 | −33.9 | 97 % | 254 | +0.82 / +0.29 | +1.86 / +0.54 (+0.50) | −0.93 · −0.04 (23/50) |
| S4 | live STRUCTURAL stop exit (L) | −0.64 | 0.063 | −38.8 | 97 % | 543 | +0.09 / −0.44 | +0.45 / −0.89 (−0.05) | **−2.00** · −0.10 (23/50) |
| S5 | Brain risk sizing + envelope, no throttle | −4.17 | −0.087 | −39.0 | 86 % | 404 | −0.67 / −1.30 | same as S4 | **−1.96** · −0.12 (17/50) |
| S6 | NEW throttle {5 %:×.75, 10 %:×.50, 15 %:×.25} (live today) | −1.65 | −0.018 | −33.6 | 87 % | 1,422 | +0.17 / −0.98 | same as S4 | **+2.12** · +0.08 (33/50) |
| S6 cost 0 | S6 with 0 bp (descriptive) | +1.46 | 0.170 | −30.3 | 87 % | 1,222 | +0.50 / −0.47 | +0.75 / −0.59 | **+2.76** vs S6 · +0.17 (39/50) |
| S6 live-literal | S6 with live `run_universe` book-shrink throttle (descriptive) | −2.61 | −0.271 | −24.4 | 31 % | 390 | −0.27 / −0.76 | same as S4 | −1.08 vs S6 · −0.26 (9/50) |
| S6 old | OLD table (15 % = halt) = EXIT_COMPARE X2 L | −3.72 | −0.605 | −22.4 | 9 % | 83 | −3.75 / +2.52 | same as S4 | — (45/50 runs stop before 2023) |

The spread across the 50 runs is very wide. S3's CAGR ranges from −11.4 to +9.0 and S6's from −6.8 to +6.1. The
outcome depends heavily on which ~250–1,400 of the 141k candidates the tie-break happens to take.

## Per-year returns (median of 50, %; 2021 = Q4, 2026 = to 10-23)
| | 2021Q4 | 2022 | 2023 | 2024 | 2025 | 2026 |
|---|---|---|---|---|---|---|
| C1 SPY (offset 0) | +9.7 | −19.5 | +24.3 | +23.3 | +16.4 | +11.4 |
| S1 | +1.1 | −22.1 | +6.8 | +9.0 | +2.3 | +8.7 |
| S2 | +0.5 | −22.9 | +8.1 | +8.0 | +7.3 | +9.5 |
| S3 | +1.1 | −20.1 | +9.7 | +6.1 | +1.0 | +8.0 |
| S4 | −3.0 | −22.5 | +6.9 | +8.1 | +3.2 | +13.3 |
| S5 | −1.7 | −22.9 | +2.3 | +3.0 | −2.8 | +5.0 |
| S6 | −2.4 | −21.2 | +4.6 | +4.2 | −1.4 | +8.5 |
| S6 cost 0 | −2.2 | −17.4 | +6.9 | +6.6 | +1.7 | +12.2 |
| C2 random → S3 | −2.0 | −28.4 | +1.8 | +1.3 | +2.7 | +15.4 |
| C2 random → S6 | −2.8 | −23.4 | +4.0 | +3.6 | +2.9 | +8.9 |

## Controls
**C1, SPY buy-and-hold** (price closes, no dividends): CAGR +11.78 %, Sharpe 0.74, maxDD −25.4 %. The median over
offsets is +10.99 %. Every account in this study is 9–17 pp/yr below it, most of them while 86–98 % long.

**C2, random entries.** Every 40th liquid bar per ticker, with the phase seed equal to the run's tie-break seed, so there
are 10 different random sets of about 37.4k trades each. They go through the same pullback, structural-rule, exit and
sizing pipeline. The Δ shown is the paired median vs the real step, so a negative Δ means random is worse.
| | CAGR | Sharpe | maxDD | trades | taken raw / adj | all raw (day-wtd) | Δ CAGR vs real | real Sharpe > random |
|---|---|---|---|---|---|---|---|---|
| random → S3 | −3.14 | −0.028 | −47.1 | 266 | −0.24 / +0.48 | +0.27 (+0.08) | −2.69 | 34/50 |
| random → S4 | −2.21 | +0.013 | −42.7 | 458 | −0.10 / +0.25 | −0.13 (−0.31) | −0.80 | 27/50 |
| random → S5 | −4.83 | −0.123 | −45.7 | 395 | −0.71 / −0.33 | −0.13 (−0.31) | −1.46 | 27/50 |
| random → S6 | −2.50 | −0.062 | −41.5 | 1,452 | −0.06 / −0.16 | −0.13 (−0.31) | −1.12 | 28/50 |

Random entries put through the live pipeline give about the same ≈ 0-to-negative account: −2.5 % vs −1.65 % at S6. The
signals beat random by about +2.7 pp CAGR in the Book-exit geometry (S3). That advantage shrinks to about +1 pp once
the structural exit, the sizing and the throttle are applied.

**C3, the market part** (raw = control mean + adj; mean % per trade, on the 96 % of trades with a control cell):
| | all candidates: raw = cm + adj | taken by the account: raw = cm + adj |
|---|---|---|
| S1 | 1.10 = 0.73 + 0.37 | 0.48 = 0.29 + 0.26 |
| S3 | 1.90 = 1.36 + 0.54 | 0.77 = 0.21 + 0.29 |
| S4 | 0.47 = 1.36 − 0.89 | 0.11 = 0.39 − 0.44 |
| S6 | 0.47 = 1.36 − 0.89 | 0.07 = 1.07 − 0.98 |

About 72 % of the headline per-trade mean (S3: 1.36 of 1.90) is market or cell drift on the fire dates, not the setup.
The account captures little of that drift (taken cm 0.21). This control uses the Book exit, so for L trades the
cm/adj split is not exit-matched. C2 is the exit-matched comparison.

Hand check (from `exit_compare_v1/trades.parquet`, not stored in RESULT.json): the median entry day has 65 candidate
trades, and the maximum is 1,990. The busiest 10 % of entry days hold 42 % of all trades, with a mean B return of
+3.57 % vs +0.61 % on the other days. The day-weighted mean of B is +0.50 % (vs +1.86 % trade-weighted), and of L it is
−0.05 % (vs +0.45 %).

## Main causes, ranked by size
1. **The base the signals start from is ≈ −3 %/yr, not SPY's +12 %.** Random entries in the same universe and
   geometry give CAGR −3.1 % (S3 geometry) to −2.5 % (S6) at about 97 % / 87 % gross. Every account loses 20–28 % in
   2022 and then earns only single digits while SPY makes +16–24 %/yr. The traded universe (liquid US stocks, equal-weight,
   under 15 % or structural stops) simply did not carry the index's drift in this window. This is the largest gap
   (about 14 pp vs SPY) and it is not about the signals.
2. **The positive per-trade mean is fire-weighted, and the account samples about day-weighted.** S3's +1.86 %/trade
   is +0.50 % day-weighted. 72 % of it is control drift that sits on a few mass-fire days (bottoms). A 10-slot account
   can take only a handful of those trades: S3 taken raw is +0.82 and taken cm is +0.21. The per-trade "edge" that a
   capacity-limited account can harvest is roughly the day-weighted number. For the live exit that number is about 0
   (−0.05 %).
3. **Costs: about 3.1 pp/yr at S6** (CAGR +1.46 with 0 bp vs −1.65; paired +2.76; Sharpe up in 39/50 runs). The
   structural exit doubles turnover (trades 254 → 543 in S3 → S4; median hold about 11 bars).
4. **The live structural exit: −2.0 pp CAGR** (S3 → S4, paired; Sharpe −0.10; maxDD −5.5 pp). This matches
   EXIT_COMPARE.
5. **Brain risk sizing vs equal weight: −2.0 pp** (S4 → S5; only 17/50 runs improve Sharpe). The tight stops push almost
   every position to the 12 % cap. The gross cap then binds (about 138k gross skips per run), and the "fits" rule
   reshuffles which trades get taken (taken adj −0.44 → −1.30). With about 400 decisions this is partly selection noise.
6. **The new throttle: +2.1 pp, but it is an artefact of the engine, not de-risking.** In the engine the throttle
   scales each order ×m but leaves the 10 % risk and 90 % gross caps at full size. A throttled book therefore holds
   about 29 smaller positions at the same 87 % gross: more diversification, not less exposure. The live
   `run_universe` also shrinks the book budgets to m × caps. Copying that (S6 live-literal) gives gross 31 %,
   CAGR −2.61 %, Sharpe −0.27.
7. Smaller effects: restricting to the live setups helps (+2.1 pp, S1 → S2). The pullback entry costs −0.9 pp at the
   account level (S2 → S3), even though per trade it looks the same.

## Caveats
- **Paired runs share the trade set.** The 50 runs differ only in tie-break order and start offset, so they are not
  independent samples of the strategy. Their spread (CAGR from −11 to +9 % in S3) shows how few decisions an account
  makes: 254–1,452 entries out of 141k–635k candidates. Steps of about 1–2 pp are within that spread. The paired Δ and
  the "Sharpe↑ runs" count are the fairer read.
- **The throttle uses booked equity.** Drawdown only moves when trades close, as in `journal.account_state`. With the
  old table, 45/50 runs froze before 2023.
- **Equal weight vs risk sizing** are different geometries: S5 is not "S4 plus a small tweak".
- **Not modelled (same as EXIT_COMPARE):** watch-tier ×0.5, high-vol ×0.75, losing-streak cuts, min R:R, the ADV cap,
  gates, regime and Opus decider, the fixed `capital=10_000` sizing base used live (the engine uses booked equity),
  integer shares, and the live ranking inside a setup (WITHIN_SETUP_V1 ev_n order). Here the order is core first, then
  random.
- **The S1/S2 next-open exit** uses the kernel's ATR% on the entry bar (D+1) for the trail, where the Book uses D.
  There were 1,021 (S1) and 391 (S2) same-bar stop-outs on the entry bar. They are booked at that session's close; the
  original engine could not close them.
- **SPY is price-only** (no dividends, about 1.3 %/yr understated).
- **adj uses a Book-exit, open-entry control,** so it is exactly matched only for S1/S2. For S3 to S6 it is "market of
  that date and cell", not an exit-matched control.
