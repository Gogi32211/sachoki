# MTF_CONF0_PERSIST_V1 — is mtf_conf 0/3 held for 3 bars a veto once coverage and thin names are controlled? (sealed 2026-11-03, k = 2, side −)

**Origin, post-hoc.** In the SEQ_V4U_V2 audit, conf 0 on t-2, t-1 and t gave −2.4 / −3.4, against −0.9 / −2.1 for a single bar.
That observation was made on both 2021-26 windows. A retrospective pass can therefore only be FORWARD_CANDIDATE, and the sealed
forward window (2026-11-04..2027-04-30, read ≥ 2027-08-15) is what confirms.

**Contract finding** (features.py). A ticker without intraday data is coded conf 0. Of 1.26 M conf-defined bars, 604 k are
uncovered, and all of them are conf 0.
- The V4 key therefore mostly says "no intraday data", which is a liquidity proxy.
- **Uncovered bars leave every arm.** The universe needs 15m coverage and a defined conf on t, t-1 and t-2.
- It also needs ATR ≤ 10 % and no ended series, as in SEQ_V4U_V2.

**Arms.**
- P3 = conf 0 on t, t-1 and t-2.
- S1 = conf 0 on t, after conf ≥ 1 on t-1.
- Q3 = conf ≥ 1 on t, in the same 3-bar buy-score state.

**Statistic.** A2w (clipped p1/p99), minus the base arm's mean in the same window × dollar-volume quintile × ATR decile cell.

- **H1:** P3 against S1. Does persistence add anything?
- **H2:** P3 against Q3. Is it the missing confirmation?

**First test.** MINE mean > −0.5 → STOP.

**Bar.** FORWARD_CANDIDATE needs all of the following:
- mean ≤ −0.5;
- block bound < 0 at α = 0.025;
- MINE and VERIFY both < 0;
- median < 0;
- ≥ 4 of the years 2022-26 negative;
- ≥ 200 days and ≥ 100 tickers.

WEAK = ≤ −0.3 and a day bound < 0.

**Forward.** mean ≤ −0.5, day bound < 0, n ≥ 150.

**Descriptive.** The uncovered conf-0 bars against covered conf 1-3 in the same cells, which is what the V4 −5 weight mostly
measures. Also raw means and medians, bands, dollar-volume quintiles and years.
