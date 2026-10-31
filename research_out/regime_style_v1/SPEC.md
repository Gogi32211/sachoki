# REGIME_STYLE_V1 — do pre-defined market states pick the paying style (oversold vs strength)? · SEALED 2026-10-31

User 2026-10-31 programme step 2 ("bazari cikluria … analitika smarti"), after SIG_MEMORY_V1 (b7c6ee8: persistence tiny; era table oversold paid 2004-12, RS/momentum 2013-26) → plan → "ki, daamtkice da daiwye". Committed before any outcome.

**Frame.** Protocol v2.1 Book21 2004-01-02..2026-10-28, trail_v2, entry open t+1 + 15 bp, A2 = excess vs date × price band × ATR quintile.
**Market state of signal day t** = computed from SPY closes up to t−1 (hist DB ≤ 2021 chained to prod by returns):
TREND = SPY_{t−1} > EWM200(SPY) ("bull") else "bear"; VOL = 20-day realised vol of SPY log returns at t−1 vs the median of that series over the previous 252 sessions → HI / LO. 4 states.
**Episode** = maximal run of consecutive sessions in the state (or state set) of a hypothesis, length ≥ 10 sessions; shorter runs are not episodes (counted). Episode window = its start date: MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (descriptive, once).
**Styles (fixed):** OS = RSI(14) < 30 or app CCI(20) < −200 · MOM = SPY-RS ✅ (close/SPY > EWM200, min 120) and RSI ≥ 60. Bars = Book21-eligible with finite A2.
**Episode spread** s_e = mean A2[OS events in e] − mean A2[MOM events in e]; requires ≥ 50 events of each style in e.

**Hypotheses** (k = 3, α = 0.05/3):
- H1: bear episodes (TREND = bear, any VOL) → s_e > 0.
- H2: bull & LO-vol episodes → s_e < 0.
- H3 switch: every day pick OS if TREND_{t−1} = bear else MOM (no episode filter). Δ = mean A2[switch book] − mean A2[always MOM] over events; day-level contrast block bootstrap (mean block 20).
**Deciding first test (MINE):** H1 / H2 stop if the expected sign appears in < 50 % of MINE episodes; H3 stops if MINE Δ < 0.
**SUPPORTED** — H1/H2: in MINE ∪ VERIFY ≥ 65 % of episodes with the expected sign · equal-weight mean |s| ≥ 0.5 pp in the expected direction · bootstrap over episodes (5,000) one-sided bound on the expected side of 0 · expected-sign mean in MINE and in VERIFY separately. H3: Δ ≥ +0.3 pp · block bound > 0 · Δ > 0 in MINE and VERIFY. WEAK = right direction with mean ≥ 0.3 (H1/H2) / ≥ 0.15 (H3) and ≥ 60 % / bound > 0 on the day bootstrap. Else NULL.
**Descriptive:** episode list (dates, length, s_e, n), the 4-state table of OS / MOM A2 per window, breadth (share of eligible stocks above their EWM50) per state, HOLDOUT, short-run count.
**Caveat (pre-stated):** event outcomes (60 bars) can run past the episode end; the state is the entry-day state, not the holding-period state.
**Consequence:** none automatic; a Brain style switch would be the user's decision.
