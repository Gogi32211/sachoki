# UNIVERSE_DRAG_V1: where does the random-entry drag come from, and does a better universe fix the Brain account?

Sealed study. Spec `spec.json`, seal `24aa127eb73c8686` (`seal.txt`). Both were committed before any computation, and `run.py` asserts
`sha256(spec.json)[:16]` equals the seal given on the command line.
Run: `nice -n 10 backend/.venv/bin/python research_out/universe_drag_v1/run.py 24aa127eb73c8686` (about 70 s).
Files: `run.py`, `RESULT.json`, `runs.csv` (every account run, 0.6 MB), `run.log`. Nothing in the Brain or the app was changed.

**Verdict (spec rules): FIELD_ONLY, for BOTH (SIZE and RS).** BOTH passes rules (1) and (2) but fails rule (3): inside the
filtered universe the signals beat random entries in 30 of 50 runs, and the rule needs 35. SIZE and RS fail rule (1).
No filter HELPS, so there is no FILTER_CANDIDATE. Read the caveat on BOTH's rule-1 pass below: it sits exactly on the threshold
(40/50), and most of it comes from the RS warm-up period, when the RS-filtered book was in cash.

## Question
BRAIN_ACCOUNT_WATERFALL_V1 found two things. Random entries in the Brain's liquid universe lose about 3 %/yr while SPY makes
+11.8 %/yr, and the live Brain account is about 0.
(A) Where does that universe drag come from?
(B) If the Brain's candidates are restricted to a better universe, does the account improve, and is the gain more than just
playing on a better field?

## Design
* **Filters, all evaluated at the fire bar D** (the signal bar), for Brain candidates and random entries alike:
  * **SIZE**: close × avg_vol_20d is in the top tercile of that date's liquid rows (cross-sectional rank pct ≥ 2/3).
  * **RS**: ratio = close / SPY close. The ticker is RS-intact if ratio_D > EMA200(ratio), using ewm span 200, adjust=False,
    on its own history, and only if it has at least 150 bars of ratio history.
  * **BOTH**: SIZE and RS.
* **Part A (descriptive).** The random entries are the waterfall's C2 sets: every 40th liquid bar per ticker, with a seeded
  phase, giving 10 sets of about 67.9k next-open trades. They go through S1 mechanics: next-open entry, Book exit, and 10
  equal-weight slots. Each bucket runs as its own account, 50 paired runs each (10 sets/seeds × offsets 0/5/10/15/20).
* **Part B (the test, k = 3).** The signals are the 141,327 pullback trades (identical to `exit_compare_v1/trades.parquet`).
  They go through the LIVE pipeline, which is the waterfall's "S6 live-like" arm: pullback entry, structural-stop exit L, Brain
  sizing plus envelope, and dd_cut {5 %:×.75, 10 %:×.50, 15 %:×.25}. The throttle shrinks the book's risk and gross budgets.
  Each filter is compared with the unfiltered account, paired on (seed, offset). The same filter is also applied to the C2
  random pullback sets (about 37.4k trades per set), which go through the same filtered live pipeline. Here set = seed, paired
  on (seed, offset).
* **The rule from the spec.** A filter HELPS only if all three of these hold:
  1. Sharpe(filtered) > Sharpe(unfiltered) in at least 40 of 50 paired runs.
  2. The median paired ΔmaxDD is not worse than −5 pp.
  3. The filtered signals beat filtered random on Sharpe in at least 35 of 50 paired runs.

  If (1) and (2) hold but (3) fails, the verdict is FIELD_ONLY.

## Reproduction (done first, exact)
* The signal trade set is identical to `exit_compare_v1/trades.parquet` (141,327 trades; ticker, d, b, q, ret_L and ret_B all
  asserted).
* **Unfiltered S6 live-like reproduces the waterfall run for run.** Medians: CAGR −2.61, Sharpe −0.271, maxDD −24.36,
  gross 30.7 %, trades 390.5. The waterfall's figures are −2.61 / −0.271 / −24.36 / 31 % / 390. The maximum per-run
  |diff| against `brain_account_waterfall_v1/runs.csv` is below 1e-14 on CAGR, maxDD, Sharpe and gross, and trades are
  identical.
* Two further exact checks: S3 (+2.21 / 0.210 / −33.93) and C2 → S3 (−3.14 / −0.028 / −47.14).
* SPY over the same calendar (1,269 sessions, 2021-10-05 .. 2026-10-23): CAGR +11.78 %, Sharpe 0.74, maxDD −25.4 %,
  2022 −19.5 %.

## Part A: where the random-entry drag comes from (C2 under S1 mechanics)
Values are medians over 50 runs. "per-trade" is the mean raw return of all random trades in the bucket, pooled over the 10
sets. "day-wtd" is the same mean with each entry day weighted equally. "taken" is the mean over the trades the account
actually entered.

| split | bucket | share of random bars | CAGR % | Sharpe | maxDD % | 2022 % | gross | per-trade % | day-wtd % | taken % |
|---|---|---|---|---|---|---|---|---|---|---|
| all | all | 100 % | −0.97 | 0.081 | −42.6 | −28.0 | 97 % | +0.16 | +0.09 | +0.19 |
| $-volume quintile | Q1 (smallest) | 20 % | **−4.48** | −0.047 | −50.4 | −18.1 | 98 % | **−0.53** | −0.69 | −0.38 |
| | Q2 | 20 % | −1.31 | 0.072 | −47.5 | −31.7 | 97 % | +0.15 | +0.05 | +0.30 |
| | Q3 | 20 % | −2.09 | 0.035 | −43.5 | −23.5 | 97 % | −0.04 | −0.11 | +0.01 |
| | Q4 | 20 % | −0.85 | 0.068 | −39.1 | −24.6 | 97 % | +0.41 | +0.38 | +0.19 |
| | Q5 (largest) | 20 % | **+4.11** | 0.304 | −36.6 | −21.5 | 97 % | **+0.83** | +0.84 | +1.10 |
| price band | $5-21 | 27 % | **−6.21** | −0.064 | −54.1 | −25.4 | 98 % | +0.12 | −0.37 | −0.51 |
| | $21-89 | 46 % | +2.69 | 0.232 | −39.3 | −18.5 | 97 % | +0.31 | +0.36 | +0.90 |
| | $89+ | 27 % | −1.20 | 0.045 | −42.8 | −30.4 | 97 % | −0.04 | +0.08 | +0.12 |
| RS-intact | yes | 36 % | +1.29 | 0.166 | −34.2 | −12.1 | 89 % | **+0.90** | +1.12 | +0.49 |
| | no | 64 % | **−4.21** | −0.056 | −48.4 | −29.8 | 98 % | **−0.24** | −0.18 | −0.44 |
| universe label (current, look-ahead) | sp500 | 26 % | +5.40 | 0.365 | −29.6 | −18.1 | 97 % | +1.20 | +1.19 | +1.36 |
| | russell2k | 35 % | +0.98 | 0.156 | −39.0 | −25.4 | 97 % | +0.37 | +0.24 | +0.58 |
| | nasdaq (non-S&P) | 39 % | **−12.95** | −0.340 | −63.6 | −38.0 | 98 % | **−0.71** | −0.80 | −1.80 |

Sector buckets are below. They are a single sector each, so the 40 % sector cap limits them to 4 of the 10 slots (gross about
34 %). Their CAGR and maxDD are therefore not comparable with the rows above. Use Sharpe and per-trade.

| sector | share | CAGR % | Sharpe | maxDD % | 2022 % | per-trade % | day-wtd % | 2022 per-trade % |
|---|---|---|---|---|---|---|---|---|
| Energy | 2.8 % | +3.12 | 0.330 | −18.6 | +7.2 | +1.65 | +1.77 | +0.66 |
| Utilities | 3.3 % | +2.12 | 0.331 | −12.1 | −2.1 | +1.39 | +1.34 | −1.45 |
| Industrials | 16.0 % | +1.45 | 0.187 | −20.0 | −9.7 | +0.76 | +0.78 | −2.49 |
| Financials | 12.9 % | +0.96 | 0.146 | −18.2 | −6.7 | +1.14 | +1.09 | −3.65 |
| Materials | 7.2 % | +0.90 | 0.139 | −20.9 | −6.8 | +0.33 | +0.28 | −1.53 |
| Technology | 13.8 % | +0.71 | 0.120 | −25.6 | −15.2 | +0.83 | +0.73 | −4.63 |
| Consumer Discretionary | 8.0 % | −0.71 | −0.012 | −22.3 | −12.1 | −0.56 | −0.33 | −3.14 |
| Healthcare | 13.1 % | −1.47 | −0.055 | −30.4 | −9.0 | −0.52 | −0.62 | −3.93 |
| Unknown (blank in sector_map) | 11.4 % | −1.38 | −0.083 | −22.8 | −10.4 | −0.47 | −0.70 | −4.26 |
| Consumer Staples | 2.8 % | −1.31 | −0.109 | −17.1 | −3.7 | −0.86 | −0.78 | −2.04 |
| Communication Services | 2.8 % | −2.67 | −0.213 | −29.6 | −14.3 | −1.67 | −1.68 | −5.48 |
| Real Estate | 5.8 % | −3.10 | −0.352 | −22.5 | −14.1 | −1.69 | −1.71 | −5.68 |

**Reading Part A.** The drag sits in the small and weak part of the field.
* By dollar volume, the per-trade mean rises roughly with size: −0.53 % in Q1, about 0 in Q2–Q3, then +0.41 % and +0.83 %
  in Q4 and Q5. The account CAGR goes from −4.5 % in Q1 to +4.1 % in Q5.
* Cheap stocks ($5-21) are the worst price band at −6.2 % CAGR.
* RS-broken names make up 64 % of the random bars and have a per-trade mean of −0.24 %, against +0.90 % for RS-intact names.
* By label, the non-S&P Nasdaq names (39 % of the bars) are the single largest drag: CAGR −13 %, per-trade −0.71 %. The sp500
  label is +5.4 %, but that label is a current membership, so it is look-ahead.
* By sector, Real Estate, Communication Services, Staples, Healthcare and Consumer Discretionary are negative per trade. Energy,
  Utilities, Financials, Industrials and Technology are positive.
* Every bucket still loses in 2022, and even the best random account (sp500, +5.4 %) is far below SPY's +11.8 %.

## Part B: the three filters on the LIVE pipeline (S6 live-like)
Values are medians of 50 paired runs. Rule (1) counts the runs where Sharpe is higher than unfiltered. Rule (2) is the median
paired ΔmaxDD in pp, where positive means a shallower drawdown. Rule (3) counts the runs where the filtered signals beat the
filtered random entries on Sharpe.

| arm | candidates | CAGR % | Sharpe | maxDD % | 2022 % | gross | trades | (1) Sharpe↑ vs unfilt. | (2) med ΔmaxDD | (3) sig > rnd | HELPS |
|---|---|---|---|---|---|---|---|---|---|---|---|
| unfiltered signals | 141,327 | −2.61 | −0.271 | −24.36 | −12.8 | 31 % | 390.5 | — | — | 29/50 | — |
| unfiltered random | ~37.4k/set | −3.02 | −0.386 | −26.85 | −15.0 | 29 % | 378.5 | | | | |
| **SIZE** signals | 53,246 | −0.13 | +0.050 | −19.98 | −10.1 | 57 % | 361.5 | **38/50 ✗** | +4.40 ✓ | **34/50 ✗** | no |
| SIZE random | ~12.5k/set | −2.15 | −0.190 | −22.39 | −15.7 | 34 % | 341.5 | | | | |
| **RS** signals | 38,522 | −3.60 | −0.358 | −23.20 | −10.2 | 36 % | 353.5 | **22/50 ✗** | +1.19 ✓ | **20/50 ✗** | no |
| RS random | ~13.2k/set | −1.97 | −0.179 | −23.08 | −12.6 | 31 % | 314.0 | | | | |
| **BOTH** signals | 15,359 | −0.99 | −0.043 | −21.44 | −10.3 | 46 % | 349.0 | **40/50 ✓** | +3.29 ✓ | **30/50 ✗** | no → FIELD_ONLY |
| BOTH random | ~4.9k/set | −2.37 | −0.145 | −19.40 | −10.4 | 38 % | 294.0 | | | | |

Paired median Δ vs unfiltered (CAGR / Sharpe): SIZE +2.91 pp / +0.38, RS −0.76 / −0.11, BOTH +1.30 / +0.24.
Paired median Δ signals − random inside the same filter (CAGR / Sharpe): SIZE +1.98 / +0.29, RS −1.00 / −0.09, BOTH +1.05 / +0.19.
Every filtered live account is still negative or flat in CAGR, against SPY's +11.8 %.

**Verdict per the spec: FIELD_ONLY (BOTH).** BOTH improves the account against unfiltered (rules 1 and 2). It fails rule (3):
inside the SIZE ∩ RS universe, random entries put through the same live pipeline do about as well (signals ahead in 30 of 50
runs, where the rule needs 35). By the spec, the gain is the field, not the signals, and the index should be considered instead.
SIZE comes closest on the signal side (38/50 and 34/50, missing both thresholds narrowly). RS alone hurts: Sharpe is not higher than unfiltered in
28 of 50 runs, and the signals fail to beat random in 30 of 50.

**Caveat on BOTH's rule-1 pass (descriptive check, not part of the verdict).** SPY's history in `bars` starts on 2021-07-26.
The RS filter needs 150 bars of ratio history, so the first RS-intact bar is 2022-02-25. RS and BOTH therefore remove 100 % of
the 2021 and early-2022 candidates: those books sit in cash from 2021-10 to 2022-02, a stretch in which the unfiltered book
lost money (2021Q4 −2.35 %). When the same curves are measured only from 2022-02-25:
* BOTH beats unfiltered on Sharpe in only **22/50** runs (vs 40/50 over the full calendar).
* SIZE beats unfiltered in 32/50 runs.
* RS beats unfiltered in 8/50 runs.

So BOTH's rule-1 pass rests on the RS warm-up period, not on how it trades. SIZE needs no warm-up.

## Descriptive
**Filters on S3** (pullback + Book exit, 10 equal-weight slots; signals only, not tested against random):

| | CAGR % | Sharpe | maxDD % | 2022 % | trades | Sharpe↑ vs unfiltered | paired ΔCAGR / ΔmaxDD |
|---|---|---|---|---|---|---|---|
| unfiltered | +2.21 | 0.210 | −33.9 | −20.1 | 254 | — | — |
| SIZE | +3.42 | 0.278 | −27.9 | −16.9 | 242.5 | 33/50 | +3.56 / +6.05 |
| RS | +1.45 | 0.173 | −29.8 | −12.3 | 238.5 | 32/50 | +2.62 / +3.02 |
| BOTH | +11.32 | 0.624 | −28.1 | −10.6 | 226 | 46/50 | +9.44 / +6.40 |

With the Book exit and equal slots, BOTH looks strong, at about SPY's level. With the live exit, sizing and throttle, it is
−1.0 %. The universe restriction does not survive the live pipeline. This S3 row has no random control in the spec, so it says
nothing about whether that gain is the signals or the field.

**Per-year returns of the live account** (medians of 50 runs, %; 2021 = Q4, 2026 = to 10-23):

| | 2021Q4 | 2022 | 2023 | 2024 | 2025 | 2026 |
|---|---|---|---|---|---|---|
| SPY (offset 0) | +9.7 | −19.5 | +24.3 | +23.3 | +16.4 | +11.4 |
| unfiltered | −2.35 | −12.84 | −0.05 | +0.40 | −1.31 | +2.65 |
| SIZE | +3.90 | −10.10 | +1.85 | +4.18 | −2.29 | +2.09 |
| RS | 0.00 (cash) | −10.25 | −2.20 | +1.04 | −4.32 | +0.08 |
| BOTH | 0.00 (cash) | −10.31 | −3.45 | +5.81 | −3.67 | +3.90 |

**Share of candidates removed:**

| filter | fires removed (of 272,913) | signal trades removed (of 141,327) | random trades removed (median set) | by year, signal trades 2021 / 22 / 23 / 24 / 25 / 26 |
|---|---|---|---|---|
| SIZE | 61.8 % | 62.3 % | 66.7 % | 64 / 62 / 60 / 62 / 65 / 62 % |
| RS | 70.0 % | 72.7 % | 64.8 % | **100** / 62 / 73 / 79 / 76 / 68 % |
| BOTH | 87.9 % | 89.1 % | 86.9 % | **100** / 85 / 89 / 92 / 90 / 87 % |

The mean per-candidate return (live exit L) rises as the filters cut the field: from +0.45 % unfiltered to +0.60 % with SIZE,
+0.90 % with RS and +0.90 % with BOTH. With the Book exit the figures are +1.86, +2.13, +3.04 and +3.31 %. The account does not
pass much of that through.

## Implementation choices
1. **RS history.** "Own history" means the ticker's rows in the de-duplicated non-index `bars` frame (`expectation.Bars`, from
   2021-06-01, with QUALIFY row_number() on UNIVERSE_PRIORITY_SQL). The ratio is close / SPY close on the same date, using
   `bars` ticker 'SPY', universe 'index'. SPY there starts on 2021-07-26, so each ratio series starts on that date. "≥ 150 bars"
   is read literally as at least 150 valid ratio observations up to and including D. Any ticker with fewer is not RS-intact, so
   no bar before 2022-02-25 is RS-intact. No other SPY source was used, because the spec names this one. A ticker's ratio
   history has no gaps after its first valid value (asserted).
2. **SIZE rank.** This is pandas `rank(pct=True)` (average ties) of close × avg_vol_20d among all of that date's liquid rows
   (close ≥ 5, $vol ≥ 3e6, finite ATR%) in the same frame, including non-candidate rows. Top tercile means pct ≥ 2/3. Part A's
   dollar-volume quintile is ceil(pct × 5) on the same rank.
3. **Where the filters apply.** They act on the candidate list (fire bar D) before the account. Pullback fills are
   per-candidate, so this is the same as filtering the fires first.
4. **Pairing.** "Paired" means the same (tie-break seed, offset), and for random entries also the same C2 set (set = seed).
   `Account.order` draws one random number per candidate, so a filtered list gets a different tie-break sequence than the
   unfiltered list under the same seed. That is inherent to the reused engine.
5. **Rule thresholds.** Rule (1) and rule (3) use a strict ">" on Sharpe. No run had a NaN Sharpe. Rule (2) uses
   Δ = maxDD_filtered − maxDD_unfiltered, where maxDD is negative, and requires the median ≥ −5.
6. **S1 mechanics in Part A.** This is the waterfall's `next_open_book` plus the equal-weight engine, including its 40 % sector
   cap. That cap binds on single-sector buckets (4 of 10 slots). The sector split was run that way, literally, and is flagged
   above. Each bucket is a separate account over the bucket's random trades.
7. **Universe label.** This is the label on the row kept by the priority de-dup (sp500 > nasdaq > russell2k). So "nasdaq" means
   Nasdaq-list names that are not labelled sp500. Labels are current memberships and are used only descriptively.
8. **Engine reuse.** The account engine is imported unchanged from `brain_account_waterfall_v1/account2.py`. That study's
   fire, pullback, next-open and C2 construction code is copied verbatim, because its `run.py` executes and writes files on
   import. The copy is verified by the reproductions above.
9. **Added descriptive check.** I re-measured the same account curves from 2022-02-25 to expose the RS warm-up. It is not in
   the spec's list. It is labelled descriptive and does not enter the verdict.
10. **No bugs found** in the reused code. The only fix during development was a numpy string-min error in my own `run.py`,
    hit before any result was printed.

## Caveats
* **Current-membership look-ahead.** The sp500, nasdaq and russell2k labels are today's memberships, so the sp500 bucket
  contains the survivors and winners of the window. Its +5.4 % is not achievable ex ante. SIZE and RS use only inputs known at
  the close of D.
* **Few account decisions.** Each live account makes about 290–390 entries out of 4.9k–141k candidates. The 50 runs share the
  same trade set and differ only in tie-break order and start offset, so they are not independent samples. Counts like 38/50
  or 40/50 sit near thresholds where a handful of different decisions would flip the count.
* **The RS warm-up** (above) favours RS and BOTH in rule 1, because they hold cash through a losing stretch for the unfiltered
  book.
* **The live-like book is mostly in cash** (gross 31 % unfiltered, 34–57 % filtered). Part of any filter's gain can come from
  holding more exposure, not from better selection. Gross is reported next to each arm.
* **The random universes shrink with the filter** (BOTH random has about 4.9k trades per set). Rule (3) is run on that smaller
  list.
* **Not modelled (same as the waterfall and EXIT_COMPARE):** watch-tier and high-vol cuts, losing-streak cuts, min R:R, the
  ADV cap, gates, regime, the Opus decider, live ranking within a setup, integer shares, and the fixed `capital=10_000` base.
  SPY is price-only.
