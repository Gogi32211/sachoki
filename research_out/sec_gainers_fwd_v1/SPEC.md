# SEC_GAINERS_FWD_V1 — sealed 2026-12-11 (spec.json is the seal; read.py is the only code)

**Question.** After a +20 % day t, buying at the t+1 open and selling at the t+5 close:
- **H1 (booster +):** does a gainer with an 8-K/6-K knowable in session t fade *less* than mapped gainers without one?
- **H2 (veto −):** does a gainer that traded ≥ 3× its shares outstanding on t (rotation ≥ 3) fade *more* than gainers with rotation < 3?

**Origin.** SEC_GAINERS_DESC_V1 (research_out/sec_events_v1, 6838a824) looked at 2004-26, so all history is seen:
- filing on t: Δc5 +1.8 [+1.3, +2.3], Δo1c5 +2.0, 21/23 years positive;
- rotation ≥ 3: Δc5 −4.1 [−5.3, −2.8], Δo1c5 −2.9, 11/12 years negative.

Only data after the seal decides. k = 2, α = 0.025 one-sided per test, split 0.005 (interim) / 0.022 (final).

## Data contract
- Inputs: the analytics lake bars_1d.parquet and the SEC_EVENTS store daily.parquet (row-aligned to the lake).
  - Store contract: PASS with warnings (research_out/sec_events_v1/README.md). Thin 2003 and raw-price steps at splits are answered there.
  - 2026-12-11 fixes: holiday index 403 and the right-edge lookahead.
- read.py fails closed if:
  - the store is not row-aligned to the lake (dates, and tickers on a 2,000-row sample);
  - fewer than 99 % of 300 sampled arm events have an 8-K/6-K accepted in [prev session 16:00, t 16:00) ET;
  - fewer than 99 % of 300 sampled base events have none;
  - the lake does not reach 5 sessions past the last event.
- Knowability:
  - filing → session by acceptance time (after 16:00 ET = next session);
  - shares as of their filing's acceptance;
  - entry at t+1 open, after the gain and the filing are known.
- The builder sec_events.py is rebuilt nightly. A hash change after the seal is recorded in the output, not hidden.

## Measurement
- **x** = close[t+5] / open[t+1] − 1 (%), winsorised 1/99.
- **M** = x − the same-day universe mean (v3 market-excess).
- **PC** = M − the mean M of base gainers in the same cell over the read window.
  - Cell = year × raw band × gain bucket × ATR tercile; cells with < 20 base events are dropped.
- Arm and base share the same universe: CIK mapped for H1, shares known for H2.

## First test (can only STOP)
- Transfer to the never-examined +10-20 % days, 2004-01-02 .. 2026-12-03, with the same code.
- Wrong sign (H1 ≤ 0 / H2 ≥ 0) → that hypothesis is closed and never read forward.
- A pass is not a confirmation (same era).

## Bar
- **SUPPORTED** = all of:
  - side × mean PC ≥ 0.19;
  - side × block bound > 0 at α;
  - ≥ 150 event days and ≥ 100 tickers.
- **Interim** 2028-01-03 (events 2026-12-14 .. 2027-12-22): SUPPORTED at α 0.005, otherwise CONTINUE.
- **Final** 2029-01-02 (events 2026-12-14 .. 2028-12-22), α 0.022:
  - SUPPORTED as above;
  - WEAK = right side ≥ 0.19 but the bound is not clear;
  - else NULL.
- Read once.

## Descriptive (no decision)
- Raw mean / median of arm and base, P(x < 0), M of arm and base.
- Yearly / quarterly PC and price bands.
- Controls:
  - H1 without a 424B / 8-K 3.02 on t;
  - H2 among caps ≥ $10M without a reverse split in 6-365 d.

**Power.** H1 2021-25 yearly +1.2…+3.2 (sd ≈ 1) → ≈ 3σ in 2 years. H2 has ~250 events a year, so its interim is mostly a sign check.

**Not changed.** Brain, V4 and UI stay as they are. A Superchart chip comes only after SUPPORTED and the user's ✅.
