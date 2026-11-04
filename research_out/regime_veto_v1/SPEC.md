# REGIME_VETO_V1 — "SPY↓ + quiet vol" as a veto for the whole edge book (sealed 2026-11-04)

Seen post-hoc in DYNAMIC_PROFILE_V1: all four profiled signals were worst on days with SPY close < EMA200 and SPY 20-day realised
vol ≤ its trailing 252-day median (a quiet, grinding downtrend): Coil-Floor −1.12, Washout −0.51, E1 −1.62, ↑↓↑ −1.85.

Calendar (computed before sealing, no outcomes): 198 regime days 2004-26 in 16 episodes (gaps ≤ 10 days merged). 2004-21: 11
episodes, mostly 2008-04..07 (57 d) and 2009-04..07 (60 d); 2013-21 only 2016-11 (3 d) → the usual MINE/VERIFY split is impossible.
2022-26: 5 episodes (2022-08, 2022-12..2023-01, 2023-02..03, 2023-10 ×2; ~75 d).

Design: DISCOVERY 2004-21 (where the idea came from; first test only) — hist edge book fires; CONFIRM 2022-26 (decides) — prod
edge fires (data/brain_edge_fires.parquet). The two profiled families (Coil-Floor, Washout) are excluded everywhere. One row per
(ticker, day); day-mean A2; delta = regime days − non-regime days. Units of evidence are EPISODES: episode bootstrap and a
calendar-shift placebo (the regime calendar shifted in time keeps its episode structure).

| hyp | claim | decides |
|---|---|---|
| H1_BOOK_VETO | CONFIRM delta ≤ −0.5, episode-bootstrap upper < 0, placebo p < 0.025, ≥ 3/5 episodes below, DISCOVERY delta < 0 | 2022-26 |
| H2_BREADTH | ≥ 70 % of prod codes (≥ 30 regime fires) negative, placebo p < 0.025 | 2022-26 |

k = 2. First test: DISCOVERY delta > −0.25 → STOP. Caveat stated in advance: the book setups were designed on 2021-26 data, so
their CONFIRM level is in-sample — the regime CONTRAST is what is tested, not the level. A veto changes the Brain → user ✅ only.
