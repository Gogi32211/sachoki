# AR_042_IPO_LONG_RUN — sealed 2026-12-25 (autonomous)

**Question.** Do operating companies in months 7-36 after their IPO, bought at the next open on any eligible day, under-perform other CIK-mapped operating companies over the Book 60-bar trade?

**Mechanism.** Investors are over-optimistic about newly public firms and issuers sell into that optimism; later holders lose to issuers, insiders and venture funds who distribute stock as the optimism fades. Persists because young firms have few skeptics, a short public record and costly shorting.

**Source.** Loughran & Ritter (1995) JF 50, 23-51 (search-checked 2026-12-25: https://ideas.repec.org/a/bla/jfinan/v50y1995i1p23-51.html: IPO firms averaged 5 %/yr over five years, 1970-90); Ritter (1991) JF from memory. Months 7-36 is OUR window (skipping the first six months: from memory, not confirmed). Counter-evidence: the effect is reported as concentrated in small IPOs and sensitive to sample period, so the prior leans to NULL at close >= 8 and $ volume >= 3 M.

**Features.** IPO date t1 = first 424B4/424B1 of the CIK with no 10-K/10-Q/20-F-family report on or before it (AR_028 definition). Chains starting after 2003-09-30 must have their first bar in [t1−7, t1+14] calendar days; chains already trading when the bar file starts are accepted on SEC dates alone. Arm = every eligible day in [t1+183, t1+1095] calendar days. Eligible: close ≥ 8, close·avg_vol_20d ≥ 3 M, ≥ 60 bars.

| arm | side | definition |
|---|---|---|
| H1_IPO_YOUNG | − veto | eligible day 183-1095 calendar days after the firm's IPO prospectus → veto |

**Universe.** mapped operating-company chains (SIC known, not 6700-6799 except 6798), eligible days, IPO chains' days before t1+183 left out; __universe__ rows  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `a3ffc976db8f4456` · events sha256 `8ce7734c11a6a961` · 2022-26 = vault.
