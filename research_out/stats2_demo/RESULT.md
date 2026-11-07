# stats2 demo — Fama-MacBeth + power (2026-11-07, descriptive re-analysis)

**Fama-MacBeth: one daily cross-sectional OLS, then the mean of the daily coefficients with a Newey-West t (lag 60).**
- Controls, all at t: dummies for P:ret60, P:e200 and P:rsi quintiles, C:atrq and C:band.
- Outcome: A_book60.

| | coefficient (pp) | NW t | MINE | VERIFY | HOLDOUT | years + |
|---|---|---|---|---|---|---|
| RS_AGE: held RS (≥ 21 d) vs fresh, among RS-intact | **+0.42** | **4.87** | +0.31 (t 2.7) | +0.41 (t 3.2) | +0.59 (t 2.3) | **21/23** |
| LEADER_BASE: quiet-leader state, with RS as a control | **−0.15** | −1.68 | −0.37 (t −2.8) | −0.10 | +0.13 | 5/23 |

- RS_AGE holds with every control at once. It survives the fullest control set we have.
- The quiet-leader filter is slightly NEGATIVE beyond RS. This confirms LEADER_BASE H2 (≈ 0): the extra conditions subtract.

**Power of RS_AGE_FWD_V1 (250 forward days, bar: mean ≥ +0.3 and lower bound > 0).**
- The daily contrast it reads has a 2013-26 mean of +0.60 over 3,447 days.
- Its long-run SE over 250 days is **0.55 pp**. Daily values are strongly autocorrelated, because 60-bar outcomes overlap and regimes persist.
- Minimal detectable effect (80 % power, α 0.05): **1.36 pp** at 250 days, 0.96 at 500, 0.78 at 750, 0.68 at 1,000.

| true effect | P(the sealed bar is met) |
|---|---|
| +0.30 | 0.09 |
| +0.48 (the 20-y estimate) | 0.16 |
| +0.58 (HOLDOUT) | 0.22 |

**Consequence.**
- The forward read **cannot confirm** a real +0.5 pp effect in 12 months, and a NULL there would be **uninformative**.
- The 20-year sealed result plus Fama-MacBeth (t 4.9, 21/23 years) is far stronger evidence than any 1-year forward read can be.
- Decision for the user: lengthen the forward window, read the sign only, or move a shorter-horizon read into the bar.
