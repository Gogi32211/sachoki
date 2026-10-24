# QUALITY_BOOK_V1: does the "quality book" beat random entries, SPY and the live Brain pipeline?

Sealed study. Spec `spec.json`, seal `baad4e40f962bc47` (`seal.txt`). Both were committed (e49492f) before any computation,
and `run.py` asserts `sha256(spec.json)[:16]` equals the seal given on the command line.
Run: `nice -n 10 backend/.venv/bin/python research_out/quality_book_v1/run.py baad4e40f962bc47` (about 35 s).
Files: `run.py`, `RESULT.json`, `runs.csv` (every windowed account run), `run.log`. Nothing outside this folder was changed.

**Verdict (spec rules): NULL.** Q3 fails. The quality book beats the live pipeline on Sharpe in 50 of 50 paired runs, but its
median paired max drawdown is 6.66 pp deeper than the live book's, and the rule allows at most 5 pp. Q1 also fails, by one run:
the signals beat random entries in the same field in 39 of 50 paired runs, where the rule needs 40. Q2 (informational) fails:
the book beats SPY on Sharpe in 10 of 50 runs.

## Question
UNIVERSE_DRAG_V1 found, descriptively, that the Brain's pullback signals restricted to SIZE ∩ RS and run with the Book exit and
10 equal slots (its S3 BOTH row) made about +11 %/yr. That configuration was found on the same 2021-26 data. This study asks,
with the RS warm-up removed, whether that "quality book" beats (Q1) random entries put through the identical pipeline in the
identical field, (Q2) SPY, and (Q3) the live Brain pipeline.

## Design
* **Window.** Fire dates and the account calendar both start on 2022-02-25, the first date the RS filter is defined. The
  calendar runs to 2026-10-23 (the end of the waterfall's common calendar, i.e. the end of the trade set): 1,170 sessions.
  The start offsets 0 / 5 / 10 / 15 / 20 count from 2022-02-25. Fires still end on 2026-07-20, as in the earlier studies.
* **Filter (SIZE ∧ RS at the fire bar D),** copied verbatim from UNIVERSE_DRAG_V1: dollar volume in the top tercile of that
  date's liquid rows, and close/SPY above its EMA200 with at least 150 bars of ratio history.
* **Arms.** All use the account engine imported unchanged from `brain_account_waterfall_v1/account2.py`.
  * **Q**: Brain live-setup pullback trades (the 141,327-trade set of `exit_compare_v1/trades.parquet`), filtered, Book exit B
    (15 % stop), 10 equal-weight slots (the S3 / X3 engine), core setups first, then the seeded tie-break. 15,359 candidates.
  * **R**: the C2 random stream (every 40th liquid bar per ticker, seeded phase, 10 sets), put through the same pullback
    geometry, the same filter and the same pipeline. About 4.9k candidates per set.
  * **U**: the same pipeline as Q without the filter (S3). 130,180 candidates after the window.
  * **L**: the live pipeline, the waterfall's "S6 live-like" arm: pullback, structural-stop exit L, Brain sizing plus envelope,
    dd_cut {5 %:×.75, 10 %:×.50, 15 %:×.25} with the live budget-shrinking throttle. Unfiltered, 130,180 candidates.
  * **SPY**: buy-and-hold of the `bars` SPY series (universe 'index') over the same calendar, price only, one curve per offset.
* **50 paired runs** per arm: tie-break seeds 20261026..35 × offsets 0, 5, 10, 15, 20. For R the C2 set is the seed.
* **Tests (k = 3).** Q1: Sharpe(Q) > Sharpe(R) in ≥ 40/50 paired runs. Q2: Sharpe(Q) > Sharpe(SPY) in ≥ 40/50 runs (not a
  gate). Q3: Sharpe(Q) > Sharpe(L) in ≥ 40/50 paired runs AND the median paired ΔmaxDD (Q − L) ≥ −5 pp.
  Verdict: PAPER_BOOK if Q1 and Q3 pass; FIELD_ONLY if Q3 passes and Q1 fails; NULL if Q3 fails.

## Reproduction (done first, before the window)
Run on the full 1,269-session calendar (2021-10-05 .. 2026-10-23), the reused code reproduces UNIVERSE_DRAG_V1's `runs.csv`
run for run. The largest per-run |diff| is below 4e-15 on CAGR, maxDD, Sharpe and gross, and trade counts are identical.

| check (unwindowed) | universe_drag arm | median CAGR % | Sharpe | maxDD % | gross | trades |
|---|---|---|---|---|---|---|
| U = S3 unfiltered | D S3 signals unfiltered | +2.21 | 0.210 | −33.93 | 97 % | 254 |
| L = S6 live-like | B live signals unfiltered | −2.61 | −0.271 | −24.36 | 31 % | 390.5 |
| Q unwindowed | D S3 signals BOTH | +11.32 | 0.624 | −28.14 | 89 % | 226 |

The signal trade set is also asserted identical to `exit_compare_v1/trades.parquet`, and the first RS-intact liquid bar is
asserted to be 2022-02-25.

## Results (windowed, 2022-02-25 .. 2026-10-23)
Medians over 50 runs (SPY: over the 5 offsets). Per-year returns are calendar-year returns; "2022" runs from the run start
(2022-02-25 + offset) to 2022-12-31, and "2026" runs to 10-23. "taken" is the mean raw trade return over trades the account
entered; "cand." is the mean over all candidates.

| arm | CAGR % | Sharpe | maxDD % | 2022 | 2023 | 2024 | 2025 | 2026 | trades | gross | cand. mean % | taken mean % |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| **Q** quality book | **+11.24** | **0.623** | −27.48 | −7.7 | +9.2 | +25.6 | +7.8 | +15.8 | 223 | 96 % | +3.31 | +2.69 |
| R random, same field | +7.32 | 0.436 | −29.95 | −12.0 | +6.8 | +13.6 | +11.7 | +4.6 | 228 | 96 % | +1.63 | +2.03 |
| U unfiltered S3 | +2.40 | 0.219 | −28.80 | −6.7 | +6.3 | +4.1 | −0.9 | +12.1 | 231 | 97 % | +2.36 | +0.87 |
| L live, unfiltered | −2.22 | −0.175 | −20.54 | −10.3 | −0.6 | −0.8 | −0.5 | +2.7 | 344.5 | 42 % | +0.68 (exit L) | −0.08 (exit L) |
| SPY | +12.58 | 0.779 | −22.75 | −12.6 | +24.3 | +23.3 | +16.4 | +11.4 | — | 100 % | — | — |

Ranges over the 50 runs: Q CAGR −0.9 .. +20.5, Sharpe 0.06 .. 1.07; R CAGR −10.4 .. +21.7, Sharpe −0.39 .. 1.02.
SPY Sharpe by offset: 0.779, 0.799, 0.841, 0.773, 0.753.

## Tests

| test | paired count | threshold | other leg | pass |
|---|---|---|---|---|
| Q1 Sharpe(Q) > Sharpe(R) | **39 / 50** | ≥ 40 | median paired Δ: CAGR +5.06 pp, Sharpe +0.25, maxDD +1.58 pp | **✗** (by one run) |
| Q2 Sharpe(Q) > Sharpe(SPY) | 10 / 50 | ≥ 40 (informational) | median Δ: CAGR −1.73 pp, Sharpe −0.17, maxDD −4.73 pp | ✗ |
| Q3 Sharpe(Q) > Sharpe(L) | **50 / 50** | ≥ 40 | median paired ΔmaxDD **−6.66 pp** (rule ≥ −5) | **✗** (drawdown leg) |

Q3's ΔmaxDD across the 50 pairs: min −18.5, quartiles −9.3 / −6.7 / −3.5, max +5.9 pp; 17 of 50 pairs are within −5 pp.
Median paired Q − L: CAGR +11.78 pp, Sharpe +0.72.

**Verdict: NULL** (Q3 fails). By the spec, no paper book is started and nothing changes.

## Descriptive
* **Q vs U (does the filter help with the Book exit?)** Q's Sharpe is higher in 44 of 50 paired runs. Median paired Δ:
  CAGR +7.19 pp, Sharpe +0.33, maxDD +0.60 pp, gross −1.1 pp, trades −7.5.
* **Per-year paired Q1 wins (Q vs R, 50 pairs each):**

  | year | Sharpe wins | return wins |
  |---|---|---|
  | 2022 (from 02-25) | 36 | 36 |
  | 2023 | 27 | 27 |
  | 2024 | 37 | 35 |
  | 2025 | 23 | 23 |
  | 2026 (to 10-23) | 37 | 36 |

  The full-window Q1 edge comes mostly from 2022, 2024 and 2026. In 2023 and 2025 the signals are close to a coin flip, or
  behind random.
* **Q1 by random set.** Q loses to random in all 5 offsets of C2 set 20261031 and wins 3 to 5 of 5 against every other set.
  By offset, Q wins 7 to 9 of 10.
* **Candidate quality.** The mean Book-exit return per candidate is +3.31 % for Q, +1.63 % for R (pooled) and +2.36 % for U.
  Inside the account, Q's taken trades average +2.69 %, against +2.03 % for R.
* **Exposure.** Q, R and U are about 96–97 % invested. L is 42 % invested. That gap is the main reason L has the shallower
  drawdown, and it is why Q3's drawdown leg fails although Q wins on Sharpe in every pair.

## Implementation choices
1. **Window, literal reading.** Fires with D < 2022-02-25 are dropped from every arm. The account calendar is the waterfall's
   common calendar cut to sessions ≥ 2022-02-25, so offset 0 = 2022-02-25. For Q and R the cut removes nothing: no SIZE ∧ RS bar
   exists before that date (asserted, Q keeps all 15,359 candidates). For U and L it removes 11,147 signal trades. The fire end
   (2026-07-20) and the calendar end (2026-10-23) are those of the reused studies.
2. **R uses the identical C2 stream.** The 10 random sets are built exactly as in UNIVERSE_DRAG_V1, over the 2021-10-04 ..
   2026-07-20 bars, then filtered (SIZE ∧ RS) and windowed. I built only their pullback part. The next-open part that
   universe_drag also built does not touch the random generator, so the sets are unchanged.
3. **Q2 pairing.** Each Q run (seed, offset) is compared with the SPY curve starting at the same offset. SPY has no seed, so
   each SPY curve is compared with 10 Q runs.
4. **Q3 ΔmaxDD** = maxDD(Q) − maxDD(L) per pair (maxDD is negative), and the median must be ≥ −5. Every Sharpe comparison uses
   a strict ">". No run had a NaN Sharpe (asserted).
5. **"Per-year paired win counts for Q1".** Q1 is a Sharpe test, so the primary per-year count compares the annualised Sharpe
   of daily MTM returns inside each calendar year (the same formula as `metrics`). Per-year return wins are shown alongside it.
   2021 is empty by construction, and the 2021 columns in `runs.csv` are NaN. The numpy "mean of empty slice" warnings in
   `run.log` come from those NaN columns.
6. **Code reuse.** The account engine and `metrics` are imported from `brain_account_waterfall_v1/account2.py`, unchanged. The
   fire, pullback, C2, SIZE and RS code is copied verbatim from `universe_drag_v1/run.py`, because those scripts execute on
   import. The copy is verified by the exact reproduction above. The only new pieces are the window, the per-year Sharpe and
   the test arithmetic.

## Caveats
* **Explored data.** The window lies inside the 2021-26 data that UNIVERSE_DRAG_V1 explored, and the Q configuration (SIZE ∧ RS,
  Book exit, 10 slots) was found descriptively on that same data. Even a PASS would only have licensed a forward paper book.
* **Few account decisions.** Each account makes about 220–345 entries. The 50 runs share one trade set (or 10 random sets) and
  differ only in tie-break order and start offset, so they are not independent. Q1's 39/50 sits one run below the threshold,
  and a handful of different decisions would flip it either way. One random set (20261031) accounts for 5 of the 11 losses.
* **The Q3 drawdown leg compares a fully invested book with a mostly-cash book** (96 % vs 42 % gross). Q wins on Sharpe in
  every pair and makes about +12 pp/yr more, but it carries equity-like drawdowns. The rule was sealed this way, and it is
  applied as written.
* **Equal weight.** The 10-slot engine ignores the Brain's risk sizing, envelope and throttle. Q is not the live account with
  a filter; it is a different book.
* **SPY is price only.** Dividends were not added (not computed here), and they would widen SPY's lead. The engine's 0.15 % entry cost applies to the
  arms, not to SPY.
* **Not modelled (as in the reused studies):** watch-tier and high-vol cuts, losing-streak cuts, min R:R, the ADV cap, gates,
  regime, the Opus decider, integer shares and slippage beyond the 0.15 % cost.
