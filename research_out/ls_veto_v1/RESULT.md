# LS_VETO_V1 — 2/2 FORWARD_CANDIDATE (seal 1a7064976760f12e)

🧩LS ≤ 10 (the bottom decile per date) is a veto on out-of-model data from 2024-01 to 2026-07. That window had already been
seen in aggregate, so FORWARD_CANDIDATE is the best label available. The deciding read is the sealed forward test
(H1F / H2F, events 2026-08..12, read on or after 2027-04-01).

| | n | days | tickers | MINE 24-01..25-03 | VERIFY 25-04..26-07 | mean | median | block bound | months < 0 | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1 vs same date | 100,014 | 580 | 3,132 | −1.41 | −1.59 | **−1.51** | −4.70 | −1.06 | 25/28 | FORWARD_CANDIDATE |
| H2 vs same date × baseline decile | 99,962 | 568 | 3,132 | −1.47 | −1.72 | **−1.61** | −4.79 | −1.18 | 26/28 | FORWARD_CANDIDATE |

**Descriptive**

- **LS adds over ATR / price / RSI.** The baseline model's own bottom decile is +0.38, so it is no veto. Within the bars
  LS puts at ≤ 10:

  | | n | mean |
  |---|---|---|
  | baseline decile 0 | 18.8 k | −0.85 |
  | baseline decile ≥ 3 | 51.9 k | **−1.97** |

  LS is most informative exactly where the baseline sees nothing wrong.
- **The effect is a cliff, not a ladder.** By LS decile, D0 is −1.56 while D1..D9 lie between −0.06 and +0.42.
  Only the bottom decile matters.
- **By price band:**

  | band | mean |
  |---|---|
  | $5-21 | **−3.7** |
  | $21-89 | −0.7 |
  | $89+ | −0.2 / −0.4 |

  Without the ATR ≤ 10 % cut the mean is −2.8 / −2.9.
- **Two-sided hit profile:** UP −2.6, DOWN +2.0, FLAT +0.6 pp. That is a genuinely worse trade, not just a calmer one.
  Ended series are 0.9 %.
- **The effect is getting smaller in 2026.** February to June were −0.2..−0.6, against −1..−3 in 2024-25.
  July 2026 was −1.0 / −4.7.
- **🧩LSG ≤ 10:** −1.27 vs date and −1.43 vs the baseline decile, 24-26/28 months. Similar to LS, but the feature list was
  user-picked, so the number is selection-inflated.
- **In-sample 2021-23** (the training window, for contrast only): −4.84 / −4.41. Out of sample the effect keeps about a third of it.
