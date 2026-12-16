# AR_032_NEW_BLOCKHOLDER_13G — sealed 2026-12-16 (autonomous)

**Question.** Does the first initial Schedule 13G (new passive ≥ 5 % blockholder) on a company in 365 days, filed OUTSIDE the Jan 15 – Feb 20 qualified-institution year-end wave, predict next-60-bar Book excess above the matched opportunity set (booster)?

**Mechanism.** A new 5 % passive block reveals sustained accumulation by a long-horizon investor; the buying was spread over weeks and the 13G discloses it late (≤ 10 days after crossing for 13d-1(c) filers), so the dispersed holders who sold to the institution lose as monitoring and follow-on buying continue. Persists because 13G is treated as routine paperwork, unlike the activist 13D.

**Source.** Brav, Jiang, Partnoy & Thomas (2008) JF (13D vs 13G contrast); Edmans (2009) JF blockholder trading and monitoring; Clifford (2008) JCF (citations from memory)

**Features.** Initial 'SC 13G'/'SCHEDULE 13G' (no /A) listed under the subject CIK, filer-agent prefix ≠ CIK. Filings dated Jan 15 – Feb 20 dropped first (QII year-end calendar wave). Qualifying = no other out-of-window initial 13G on the CIK in the prior 365 calendar days and < 8 in the prior 1095 days; same-day groups = one event. Event day = chain's first bar strictly after filingDate (≤ +7 cal days), Book21-eligible (close ≥ 8, close·avg_vol_20d ≥ 3 M). H1_13G = every qualifying event.

| arm | side | definition |
|---|---|---|
| H1_13G | + booster | first out-of-window initial 13G on the subject CIK in 365 d, first session after the filing date → booster |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `79bcafdf3c944736` · events sha256 `d7b0e7b9959af97a` · 2022-26 = vault.
