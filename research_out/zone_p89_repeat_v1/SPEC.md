# ZONE_P89_REPEAT_V1 — sealed 2026-11-21 (Protocol v3, k = 2, α = 0.025, side +)

**Question.** Inside an active daily zone (liquid-500, point-in-time), does the 3rd-or-later P89 cross raise the chance of an UP
break (H1) and the Book60 market-excess return (H2)?

**Origin.** AMD Feb-Apr 2026: P89 on 02-09, 02-24, 04-01 (3rd), 04-02 (4th) → UP 04-08. Descriptive 2004-12 (labels only): 3rd / 4th+
P89 +4.6 / +4.2 pp P(UP) over position-decile cells; post-hoc best of 30 cells. 2004-12 labels were seen → VERIFY 2013-21 decides,
HOLDOUT 2022-26 (unseen) must agree in sign, MINE descriptive.

**Zone / signals (frozen).** zones.py at 1da67ded: 20-bar box ≤ 3.5 ATR held 10 sessions; break = close beyond box ± 0.5 ATR within 60.
P89 = open < EMA89 < close; k counted from the box start. Event = first zone day with P89 and k ≥ 3 (one per zone).

**Cells.** year × $-vol quintile × ATR quintile × position decile in the box.

| | outcome | base | bar |
|---|---|---|---|
| H1 | 1[break UP] | all zone days, same cell | ≥ +2.0 pp |
| H2 | Book60 M | zone days without P89, same cell | ≥ +0.19 |

First test: VERIFY H1 < +1.5 pp → STOP (both). SUPPORTED: bar, block bound > 0, ≥ 6/9 years, ≥ 200 days, ≥ 100 tickers, HOLDOUT > 0.
WEAK: half the bar and day bound > 0.
