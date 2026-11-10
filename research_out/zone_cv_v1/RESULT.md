# ZONE_CV_V1 — 0/2 NULL

Seal 2d2cbff89f058ed0. Ticker holdout of 880 / 900 names: 20 fetches failed, including during an internet outage 15:19-17:25. Window 2022-01..2026-08. 🏛 TR code unchanged since the seal (4ef264ed54431ae5). 16,106 exits, 12,734 of them matched and matured (join 99.8 %).

| test | arm n / days / tickers | Δ mean | median x | bound | years | verdict |
|---|---|---|---|---|---|---|
| A two-sided exit bar = veto (−) | 694 / 431 / 443 | **+0.87** (wrong sign) | −3.87 | upper +3.54 | 2022 +0.2 · 2023 +4.6 · 2024 −1.8 · 2025 +2.1 · 2026 −0.7 | NULL |
| B accumulation range with ≥ 3 two-sided bars → UP exit (+) | 109 / 96 / 98 | +3.64 | **−2.33** | lower **−0.81** | 2025 −4.0, others + | NULL |

**Reading.**
- **The discovery hints did not survive on other names.**
  - A: the discovery's −3.1 / −2.1 became +0.87 here.
  - B: +3.6 is a tail. The median is below the control, and with the top 20 removed it is +5.5, so a few big winners carry it. The <$21 band alone gives +9.1.
- **Shape (post-hoc).** Two-sided bars come with fatter tails: the mean rises and the median falls, in both arms. Two-sided agreement around an exit looks like a volatility marker, not a direction marker. It would need its own sealed test, not this one.
- **Range type matters (descriptive, small cells):**
  - DOWN exits from DOWN ranges with a two-sided exit bar: +4.36 (median +3.48), but n is only 35.
  - UP exits from UP ranges with a two-sided exit bar: −0.11 vs +0.66.
- **Action (spec).** The 🤝 tooltip now says both hints did not hold. No forward seal follows. Nothing changes in the Brain.
