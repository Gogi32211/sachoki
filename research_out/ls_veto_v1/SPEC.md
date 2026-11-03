# LS_VETO_V1 — is 🧩LS ≤ 10 a veto? (sealed 2026-11-03, k = 2)

**Origin.** MOVE_PROFILE_V1 measured 🧩LS ≤ 10:
- A2 −4.27 on 2021-23, which is the model's training window;
- A2 −1.03 on 2024-26.

LAYER_REGIME_V1 found the LS v2 out-of-sample spread comes mostly from the bottom quintile. LS cannot be built on 20 years:
its volume layers (UDN★V / L-VX / OVD) start in 2021.

**Data.** `data/layer_score_hist.parquet`: the displayed LS v2, trained on 2021-10..2023-12 only. It contains:
- `ls_pct`, the per-date percentile;
- `ls_base`, the frozen ATR / price / RSI baseline model.

**Universe.** Scored liquid bars that are out of sample (`ins` False), Book21-eligible, with ATR ≤ 10 %.

**Hypotheses** (side −, veto):
- **H1:** x = A2 − the mean A2 of the same date's bars with LS > 10.
- **H2:** the same, but compared only with bars in the same baseline decile. This measures what LS adds over ATR/price/RSI.

**Windows** (purged): MINE 2024-01..2025-03, VERIFY 2025-04..2026-07. These years were already seen in aggregate (MOVE_PROFILE),
so the best label is **FORWARD_CANDIDATE**.

**First test.** MINE mean x > −0.25 → STOP.

**Bar for FORWARD_CANDIDATE**
- mean ≤ −0.5;
- block bound < 0;
- MINE and VERIFY < 0;
- ≥ 2/3 of months < 0;
- max month share ≤ 0.15;
- ≥ 200 days and ≥ 100 tickers.

WEAK: mean ≤ −0.3 and day bound < 0.

**Forward.** H1F / H2F on events 2026-08..2026-12, read once on or after 2027-04-01. Pass: mean ≤ −0.5 and day bound < 0.

**Descriptive**
- Two-sided hit profile.
- Median, bands, ATR, ended-series share.
- Decile ladder.
- Baseline bottom decile alone.
- LSG ≤ 10.
- The arm without the ATR cut.
- Per month.
- In-sample 2021-23, for contrast.
