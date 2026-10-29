# V15_DIGITS_V1 — the other five 💥15m digits on 20 years · SEALED 2026-10-29

User 2026-10-29, after V15_DU_V1: "modi es danarchenebic Seamowme 20 welze". The design is exactly V15_DU_V1's approved plan (research_out/v15_du_v1/SPEC.md), applied to each digit. It is committed before any outcome for these digits.

**Digits** (session t; O, C, M as in the app's 💥15m, normalised by the mean of the middle 15m blocks):
- O = the first 15 min;
- M = the largest middle block;
- C = the last 15 min;
- Δ = M − C;
- ΔO = O − M.

Source: research_out/v15_du_v1/data/v15_all.parquet (24.1 M sessions, Massive 1m 2003-26).

**Unchanged from V15_DU_V1.**
- Frame: Book2 on bars_hist_2026, entry at open t+1.
- Windows: MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26, descriptive only.
- Shape control: A2r. A2r decides; raw A2 is reported.
- Cuts: deciles, p10 and p90 frozen on MINE.

**Deciding first test, per digit** (MINE A2r decile ladder): STOP → that digit is NULL if |D10 − D1| < 0.5 pp or |Spearman ρ| < 0.6.

**Hypotheses.**
- Per digit: HI (≥ p90) vs the middle, and LO (≤ p10) vs the middle.
- k = 10, two-sided, α = 0.05/20 per side.

**Verdict on MINE ∪ VERIFY, per test.** SUPPORTED requires all of the following:
- the digit passed its first test;
- |Δ| ≥ 0.5 pp;
- the block bound is beyond 0 on the observed side;
- the MINE sign equals the VERIFY sign;
- ≥ 12/18 years with that sign;
- ≥ 200 days and ≥ 100 tickers in each arm;
- no year > 25 %.

WEAK = |Δ| ≥ 0.3 with the iid-day bound beyond 0, on a digit that passed its first test. Else NULL.

**Reported:** price bands, the raw contrast, HOLDOUT, and the turn share by decile (descriptive).

**Consequence:** colours or display changes are the user's decision.
