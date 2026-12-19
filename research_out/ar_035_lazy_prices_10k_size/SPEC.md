# AR_035_LAZY_PRICES_10K_SIZE — sealed 2026-12-19 (autonomous)

**Question.** Does a large year-over-year change in the size of a company's complete 10-K submission (top quintile of |Δ ln size| vs its own previous 10-K) predict next-60-bar Book under-performance (veto), and a near-identical 10-K (bottom quintile) out-performance (booster)?

**Mechanism.** Firms change their annual report mainly when something changes for the worse (new risks, litigation, restructuring); investors skim boiler-plate and miss the change, so holders of 'changers' lose to careful readers as the news resurfaces, while 'non-changers' are quietly safe. Persists because reading long filings is costly and attention is limited.

**Source.** Cohen, Malloy & Nguyen (2020) JF 'Lazy Prices'; Loughran & McDonald (2014) JF 'Measuring readability in financial disclosures' (file size) (citations from memory)

**Features.** Per CIK, original 10-K/10-K405 filings (no amendments, no 10-KSB) by filingDate; consecutive pair valid if gap 300-450 calendar days, both sizes ≥ 20 kB, same isXBRL and isInlineXBRL flags, same primary-document extension. dl = |ln(size_cur / size_prev)|. pct = rank of (dl, cik, fd) inside the trailing pool of valid pairs from all mapped CIKs with filingDate in [fd − 365, fd] (pool ≥ 500). Event d = first Book21-eligible bar (close ≥ 8, close·avg_vol_20d ≥ 3 M) of a mapped chain with filingDate < d ≤ filingDate + 7 calendar days. H1_CHANGER = pct ≥ 0.8; H2_SAME = pct < 0.2.

| arm | side | definition |
|---|---|---|
| H1_CHANGER | − veto | top-quintile |Δ ln 10-K size| vs own previous 10-K → under-performance veto |
| H2_SAME | + booster | bottom-quintile |Δ ln 10-K size| (near-identical 10-K) → booster |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `22901ec6eb5e2ed5` · events sha256 `6f4904ae41666527` · 2022-26 = vault.
