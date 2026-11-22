# AR_009_LONG_TERM_REVERSAL — sealed 2026-11-22 (autonomous)

**Question.** Do stocks in the day's bottom decile of the 12-month return that ended one year ago (months 13-24, last 12 months skipped) out-perform, and the top decile under-perform, the rest of the eligible universe over the Book 60-bar trade, with price band and ATR-quintile matched?

**Mechanism.** Extrapolating investors over-react to long runs of bad/good news and push prices past value; patient contrarian capital that holds multi-year losers is paid when fundamentals mean-revert (De Bondt & Thaler 1985; Lakonishok-Shleifer-Vishny 1994). Persists through career risk: managers will not hold ugly multi-year losers. Formation months 13-24 so the 12-month momentum window (AR_007 showed losers keep losing) is excluded.

**Source.** De Bondt & Thaler (1985) JF; Lakonishok, Shleifer & Vishny (1994) JF; Fama-French long-term reversal factor (months 13-60)

**Features.** lr = ln(close_t/close_t-1) per chain, |lr| > 0.69 NULL; LTR = sum of clean lr over bars t-503..t-252 (≥ 230 clean returns, ≥ 504 prior bars); daily deciles in the liquid cross-section (close ≥ 8, close·avg_vol_20d ≥ 3 M, ≥ 200 names, ties by sym). H1_LTR_LOSER = decile 1 → booster; H2_LTR_WINNER = decile 10 → veto.

| arm | side | definition |
|---|---|---|
| H1_LTR_LOSER | + booster | LTR bottom decile of the day (multi-year over-reaction loser, last 12 months skipped) → booster |
| H2_LTR_WINNER | − veto | LTR top decile of the day (multi-year glamour winner, last 12 months skipped) → veto |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `543156fcf18a2c4e` · events sha256 `7ab0b96fec729327` · 2022-26 = vault.
