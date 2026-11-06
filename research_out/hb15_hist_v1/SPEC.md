# HB15_HIST_V1 — 🧗 High-Base 15m-Dip on 2004-21 (first out-of-sample test)

**Question.** HB15 was designed in 2026-07 on 2021-26 with ~5,504 variants tried (DSR 0.000) and has never had an out-of-sample
window. The 1-minute archive (2003-21) now lets us rebuild its 15-minute trigger for 18 unseen years. Does it beat the matched
opportunity set there — and in the most volatile names (ATR q5), where the 2021-26 console read was strongest (+4.36 vs +0.71)?

**Definition (unchanged from edge_replay.E_highbase15).** close > EMA200 · RSI14(1D) 40-60 · close ≥ 85 % of the 20 prior highs ·
green bar · the day's minimum 15m RSI14 ≤ 28 (regular session, Wilder, continuous across days). Entry next open (Book21).

**Data contract first.** Our 1m-built day-min RSI vs the app's own 15m cache on 2021-08..12: ≥ 50,000 matched days,
≥ 90 % within 3 RSI points, trigger Jaccard ≥ 0.70. FAIL → STOP, no outcome computed.

| test | arm | base | side |
|---|---|---|---|
| H1_HB15 | HB15 | eligible, not HB15 | + |
| H2_HB15_ATRQ5 | HB15 ∧ ATR q5 | eligible ATR q5, not HB15 | + |

k = 2, α = 0.025 one-sided. MINE 2004-12, VERIFY 2013-21, purged; 2022-26 not used.
First test: MINE Δ < +0.25 pp → STOP. SUPPORTED = verdict_v2 (pooled mean ≥ +0.5, block bound > 0, ≥ 12/18 years, max year
share ≤ 0.25, ≥ 200 days, ≥ 100 tickers) and both MINE and VERIFY Δ > 0. WEAK = ≥ +0.3 and day bound > 0. Else NULL.
Descriptive: C1 = HB15 vs the same context without the 15m trigger; HB15 ∧ ATR q1-4; bands; median; top-20 removed; trim.
