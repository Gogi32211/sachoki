# AR_044_CONTINUING_OVERREACTION — sealed 2026-12-27 (autonomous)

**Question.** Holding past 12-month return fixed, does the trend in return-signed dollar volume (continuing overreaction CO, 12 months, one-month gap) rank next-60-bar Book excess: top decile (rising buying conviction) out-performs, bottom decile (rising selling conviction) under-performs?

**Mechanism.** Biased self-attribution: public news that confirms a private view raises confidence more than contradicting news lowers it, so trading in the same direction intensifies month after month. Late over-confident buyers (sellers) keep pushing the price; earlier holders gain from them until the later reversal. Persists while the feedback lasts, because its end is unknown and betting against it is risky.

**Source.** Byun, Lim & Yun (2016) JFQA 51(6) 2015-2046. Definition read 2026-12-27 in the full text of the working-paper version (https://qiniu-images.datayes.com/MC20_92_p17e48oa301ctn1k8f20uqq1i031.pdf): eq. 1-2 (dollar volume, sign of monthly return, weights J..1, J = 12), one-month gap, 3-12 month holding, momentum-quintile x CO-decile double sort (Table 6A). The published version was not read

**Features.** Per stitched chain, calendar-month return and dollar volume (sum of close*volume). For days of month M the window is months M-13..M-2 (all 12 required, consecutive, dollar volume > 0, no |ln(1+r)| > 1.1). CO = sum of weight * dollar volume * sign(return), weight 12 for the newest month down to 1 for the oldest, divided by the 12-month mean dollar volume. Liquid cross-section of the day (close >= 8, close*avg_vol_20d >= 3 M, >= 500 names): quintiles of the 12-month log return over the same window, then CO deciles within each quintile, ties by sym. First events 2004-11-01. Backward only.

| arm | side | definition |
|---|---|---|
| H1_CO_UP | + booster | CO top decile within the day's momentum quintile → booster |
| H2_CO_DOWN | − veto | CO bottom decile within the day's momentum quintile → veto |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `36a6c01636feb98b` · events sha256 `a53d656519119325` · 2022-26 = vault.
