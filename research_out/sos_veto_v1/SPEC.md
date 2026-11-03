# SOS_VETO_V1 — is a Wyckoff SOS bar a veto? (sealed 2026-11-03, k = 2)

**Origin.** MOVE_PROFILE_V1 (2021-26, descriptive) put both SOS marks on the ↓ side in both eras: fewer +15 % first,
A2 −1.3 / −2.2. 2004-21 has not been looked at for SOS.

**SOS** = ad_fresh (a bull T-flip within 12 bars of a bear Z-flip, in the lower half of the 20-bar range)
AND EMA50 < EMA200 AND a Williams-VIX-fix spike.
- **H1:** `phys_wyc == 'SOS★'` (bar_physics).
- **H2:** `wyc_phase == 'SOS'` (the TZ/WLNBB Wyckoff engine). It is a superset: 98 % of SOS★ are also wyc SOS.

**Data.** The stored columns of the 20-year hist DB. They match a fresh run of the production code (87/87 SOS★ on 40 tickers).

**Universe.** Book21-eligible, finite A2, ATR ≤ 10 %, and at least 200 bars into the DB's series (EMA200 warm-up).

**x** = A2 − the mean A2 of the universe's non-arm bars on the same date. The claimed side is negative (veto).

**Windows** (purged): MINE 2004-01-02..2012-12-31, VERIFY 2013-01-02..2021-09-30.
HOLDOUT 2021-07..2026-07 is descriptive only, because that is where the idea came from.

**First test.** MINE mean x > −0.25 pp → STOP for that hypothesis.

**Bar.** `verdict_v2(side = −1, α = 0.025)`.
- SUPPORTED: mean ≤ −0.5, block bound < 0, MINE and VERIFY < 0, ≥ 12/18 years < 0, max year share ≤ 0.25, ≥ 200 days, ≥ 100 tickers.
- WEAK: mean ≤ −0.3 and day bound < 0.
- Otherwise NULL.

**Descriptive**
- Two-sided hit profile: +15 % first / −15 % first / neither.
- Median vs mean, price bands, ATR, ended-series share, and the arm without ended series.
- The arm without the ATR cut.
- Rule parts:
  - C1: bounce in a downtrend without the spike;
  - C2: spike without the bounce;
  - C3: the full rule without precedence.
- Edge fire-days with vs without SOS on the same date.
- Per year, and HOLDOUT.
