# AR_006_PRICE_DELAY_NEGLECT — sealed 2026-11-19 (autonomous)

**Question.** Do stocks in the day's top decile of Hou-Moskowitz price delay D1 (share of their 52-week return variance explained only by LAGGED market returns) out-perform, and the bottom decile under-perform, the rest of the eligible universe over the Book 60-bar trade, with price band and ATR quintile matched?

**Mechanism.** Neglected stocks with few informed followers incorporate market-wide news late (information friction); by Merton's (1987) investor-recognition logic their holders are under-diversified and demand a premium, paid by the investors who crowd into well-known, fast-reacting names. It persists because the friction (low recognition) is itself the source and cannot be arbitraged away cheaply.

**Source.** Hou & Moskowitz (2005) RFS 18 'Market frictions, price delay, and the cross-section of expected stock returns'; Merton (1987) JF

**Features.** lr = ln(close_t/close_t−1) per ticker chain, |lr| > 0.69 → NULL; m_t = same-day EW mean simple return over liquid names (close ≥ 8, close·avg_vol_20d ≥ 3 M, ≥ 200 names), lm = ln(1+m). Block returns = trailing 5-bar sums (all 5 valid). On d: 52 non-overlapping blocks ending d, d−5 … d−255; OLS of stock blocks on 1 + market block (restricted) and + market blocks lagged 1..4 (unrestricted); D1 = 1 − R²r/R²u. Liquid names on d with all 52 blocks valid; daily deciles (≥ 200 names, ties by sym). H1_DELAY_TOP = decile 10 → booster; H2_DELAY_BOTTOM = decile 1 → veto.

| arm | side | definition |
|---|---|---|
| H1_DELAY_TOP | + booster | D1 top decile of the day (slow, neglected stock earns a recognition premium) → booster |
| H2_DELAY_BOTTOM | − veto | D1 bottom decile of the day (fast, well-known stock, no premium) → veto |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `66626b434b15c98f` · events sha256 `94abc0578b67b47c` · 2022-26 = vault.
