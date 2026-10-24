# PUMP_ANALOG_V1 — out-of-sample check of the daily pump analogs (2026-10-24)

Not a sealed study. It checks whether `backend/pump_analog.py`'s nearest-40 analogs carry information.

**Setup**
- Every pump 2024-01..2026-07, n = 9,719 on 645 days. A pump is close ≥ +15 %, close ≥ $2 and dollar volume ≥ $10M.
- Analogs are drawn only from pumps whose 60-session outcome was already known on the day: history ≤ d − 61 sessions, with the same earnings flag.
- The prediction is the analogs' median 20-session return. The actual is that pump's 20-session return, measured from the pump close.

| | Spearman pred → actual r20 | by year 2024 / 25 / 26 |
|---|---|---|
| all pumps | 0.41 | 0.43 / 0.40 / 0.42 |
| analog "gave back half" → actual | 0.35 | 0.41 / 0.31 / 0.33 |
| analog "+30 % more" → actual | 0.14 | 0.18 / 0.13 / 0.12 |

**Within price band × earnings**
- Non-earnings pumps: $2-5 0.32 · $5-8 0.35 · $8-21 0.34 · $21-89 0.43 · $89+ 0.56.
- **Earnings pumps: 0.19 / 0.04 / −0.03 / 0.04, i.e. no ranking power.**
- Partial Spearman given price is 0.41.
- Day-clustered top-quintile minus bottom-quintile r20 for non-earnings pumps: **+34 pp, CI [+29, +39], 452 days.**

**Quintiles of the analog prediction, non-earnings pumps (actual medians)**

| quintile | r20 | gave back half | +30 % more |
|---|---|---|---|
| Q1 | −41 % | 90 % | 30 % |
| Q2 | −25 % | 83 % | 38 % |
| Q3 | −8 % | 73 % | 44 % |
| Q4 | −5 % | 71 % | 43 % |
| Q5 | −2 % | 61 % | 40 % |

Even the best non-earnings quintile has a negative median. The analogs sort *how hard* a pump fades; they do not find pumps that keep going.

The strongest single features are dist_hi (ρ +0.30, a pump near the 52-week high fades less) and close_pos (+0.23, closing at the high of the day).

**Caveats**
- r20 is close-to-close from the pump close, not a tradable book (the next open's median is −0.5 %).
- Unsealed, k = 1 descriptive check.
- Not a Brain input: the user's rule is "vetod arsad ar chasva jer".
