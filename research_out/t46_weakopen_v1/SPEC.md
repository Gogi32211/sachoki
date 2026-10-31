# T46_WEAKOPEN_V1 — T4 / T6 after a weak open (gap depth, dip from the open) · SEALED 2026-10-31

User 2026-10-31: T46_FIRST1H_DESC_V1 (f549341, descriptive 2021-26) showed T4/T6 days with a weak first 1H bar (T5/T12/Z1G) above strong openings → "ki, gegma dawere" → plan → "ki, daamtkice da daiwye". Committed before any outcome.
Note: T4 and T6 open at/below the previous close BY DEFINITION (engulfing), so the 1D proxy is the DEPTH of the open and the DIP after it, not "gap down yes/no".

**Frame.** Protocol v2.1 Book21 2004-01-02..2026-10-28, trail_v2, entry open t+1 + 15 bp, A2 = excess vs date × price band × ATR quintile.
Windows (purged): MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26. The descriptive 1H look came mostly from 2024-26 = HOLDOUT, so HOLDOUT is NOT independent here; the verdict uses MINE ∪ VERIFY only.
Codes as in T6_RSICCI_V1. E_T4 = code T4 & previous code Z*; E_T6 = code T6 & previous code T*.
Features of bar t (known at its close): GAP = (close_{t−1} − open_t) / ATR14_t (ATR = frame atr_14); DIP = (open_t − low_t) / (high_t − low_t).
Terciles: cut points computed on MINE E of each family, frozen, applied to all windows.

**Hypotheses** (k = 4, booster, α = 0.05/4): Δ = A2[top tercile] − A2[bottom tercile] for
H1 T4·GAP · H2 T4·DIP · H3 T6·GAP · H4 T6·DIP.
First test (MINE): Δ < +0.3 → that H is NULL.
SUPPORTED: Δ ≥ 0.5 on MINE ∪ VERIFY · contrast block bound (stationary bootstrap over event days, mean block 20) > 0 · MINE and VERIFY Δ > 0 · ≥ 12/18 years Δ > 0 · max year share ≤ 0.25 · ≥ 200 days and ≥ 100 tickers per arm. WEAK = Δ ≥ 0.3 and the day bound > 0. Else NULL.

**Descriptive.** all three terciles per window (dose-response) · the same terciles on ALL green bars (c > o; own MINE cut points) — is it T4/T6 or any reclaim day? · 1H agreement 2021-07+: share of weak first-1H codes (T5, T12, Z1G, T11, Z1) by DIP and GAP tercile · price bands · yearly · HOLDOUT (non-independent).
**Consequence:** none automatic.
