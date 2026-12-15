# AR_031_LAST_HOUR_INSTITUTIONAL_FLOW — sealed 2026-12-15 (autonomous)

**Question.** Does the persistence of the LAST-30-MINUTE return over 21 sessions (closing-flow drift, t-like Σ/√Σ²) rank next-60-bar Book excess: bottom decile (persistent closing selling) under-performs, top decile (persistent closing buying) out-performs?

**Mechanism.** Institutions execute near the close (VWAP/close benchmarks, index and fund flows, MOC orders) while retail trades the open and midday. A stock that keeps being sold in the last 30 minutes for weeks is being distributed by institutions to the less-informed holders; persistent closing buying is accumulation. Retail holders lose as the institutional supply/demand continues. Persists because the closing-flow imbalance is invisible on daily bars.

**Source.** Bogousslavsky & Muravyev (2023) 'Who trades at the close? Implications for price discovery and liquidity'; Gao, Han, Li & Zhou (2018) JFE 'Market intraday momentum'; Lou, Polk & Skouras (2019) JFE tug of war (citations from memory)

**Features.** Per raw symbol and full session day (exactly 7 1h bins spanning 6 h; half-days skipped): LH = ln(close_bin7 / close_bin6) = last-30-minute return. Over the last 21 valid days (span ≤ 35 calendar days, no |LH| > 0.2): LHT = Σ21 LH / sqrt(Σ21 LH²). Daily deciles within the liquid cross-section (stitched close ≥ 8, close·avg_vol_20d ≥ 3 M, ≥ 200 names), ties by sym. Within-day ratios only (no corp-action basis issue); backward windows only.

| arm | side | definition |
|---|---|---|
| H1_LH_BOTTOM | − veto | LHT bottom decile of the day (persistent last-30-min selling = institutional distribution) → veto |
| H2_LH_TOP | + booster | LHT top decile of the day (persistent last-30-min buying = accumulation) → booster |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `c10b43c33c3e0392` · events sha256 `e502b5d449622ca0` · 2022-26 = vault.
