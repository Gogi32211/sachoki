# AR_028_INDUSTRY_IPO_COMPETITION — sealed 2026-12-12 (autonomous)

**Question.** When an industry (SIC3) is hit by an abnormal IPO wave (≥ 2 new listings in 90 days and ≥ 2× its trailing 3-year rate), do its seasoned liquid incumbents under-perform the matched opportunity set over the Book 60-bar trade entered the session after the wave-confirming IPO filing?

**Mechanism.** Newly public rivals arrive with fresh capital, IPO-process information and aggressive growth; incumbents' margins and share erode, but investors read the IPO wave as sector validation and price the competitive threat slowly. Holders of incumbents lose to the entrants' capital and to informed sellers; it persists because the erosion shows up only gradually in later reports.

**Source.** Hsu, Reed & Rocholl (2010) JF 'The new game in town: competitive effects of IPOs'; Chemmanur & He (2011) JFE 'IPO waves, product market competition, and the going public decision' (citations from memory, not web-verified)

**Features.** IPO = CIK with SIC (6770 / 67xx funds excluded, 6798 REIT kept) whose first 424B4/424B1 date t1 precedes any 10-K/10-Q/20-F-family filing; IPO date = t1. Wave trigger for SIC3 s at IPO date t: n90 = IPOs in s in (t−90, t], base = IPOs in (t−1185, t−90] × 90/1095; trigger if n90 ≥ 2 and n90 ≥ 2·base. Incumbents: mapped chains with the same SIC3, > 250 bars before d, CIK not itself an IPO in (d−365, d]; d = first chain bar in (t, t+7 cal. days], Book21-eligible (close ≥ 8, close × avg_vol_20d ≥ 3 M). One event per incumbent per 63 bars.

| arm | side | definition |
|---|---|---|
| H1_IPO_WAVE | − veto | seasoned incumbent in a SIC3 with an abnormal IPO wave, session after the wave-confirming IPO prospectus → veto |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `e4e318800a5ac1c6` · events sha256 `711c002c60ca43ff` · 2022-26 = vault.
