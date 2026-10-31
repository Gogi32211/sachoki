# RSICCI_CROSS_V1 — the RSI>50 & CCI>0 transition bar · SEALED 2026-10-31

User 2026-10-31: "kidev mainteresebs es gadasvlebi rodesac cci>0 da rsi>50" → 5-line plan → "ki, daamtkice da daiwye". Committed before any outcome.

**Frame.** Protocol v2.1 Book21, 2004-01-02..2026-10-28, trail_v2, entry open t+1 + 15 bp, A2 = excess vs date × price band × ATR quintile.
Windows (purged): MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (descriptive, once).
RSI = frame rsi_14; CCI = app CCI(20) (studio/enricher.py formula) per chain, from the chain's 20th bar. Codes (for T6) as in T6_RSICCI_V1 (stitched DB, rows_of("sym"), shape check).
U = Book21-eligible bars with finite A2, RSI, CCI and a finite RSI/CCI on the previous bar of the same chain.
For H2 only, U additionally needs a code.

**Event.** IN_t = RSI_t > 50 & CCI_t > 0. X = U & IN_t & ¬IN_{t−1}.
- H1: X.
- H2: X & code_t = T6.
- H3: X & (∃ s ∈ [t−20, t−1] with RSI_s < 40 & CCI_s < −100), within the same chain. Disclosure: H3's oversold definition comes from the post-hoc cell seen in T6_RSICCI_V1 (e3028aa); the event itself (the later transition) was not looked at.

**Deciding first test (MINE).** If none of H1-H3 has MINE mean A2 ≥ +0.3 → STOP, all NULL.

**Verdict** (k = 3, one-sided long, α = 0.05/3): verdict_v2 on MINE ∪ VERIFY (mean ≥ 0.5, block bound > 0, ≥ 12/18 years, VERIFY sign = MINE sign, ≥ 200 days, ≥ 100 tickers, year share ≤ 0.25), additionally MINE and VERIFY means both > 0. WEAK = mean ≥ 0.3 and the iid-day bound > 0.

**Controls / descriptive (no verdicts).**
- Being vs crossing: U & IN_t & IN_{t−1} (already in the zone).
- One vs both: RSI-only transition (RSI crosses 50 up, CCI ≤ 0) and CCI-only transition (CCI crosses 0 up, RSI ≤ 50).
- Order within X: both crossed on the same bar vs RSI already > 50 (CCI completed it) vs CCI already > 0 (RSI completed it).
- For H2 / H3: the same condition on non-transition bars (T6 inside the zone; zone bars after a deep-oversold dip).
- Price bands $5-21 / $21-89 / ≥ $89; HOLDOUT; yearly; median A2.

**What would change my mind:** if X ≈ "already in the zone", the transition carries nothing beyond the momentum state.
**Consequence:** none automatic.
