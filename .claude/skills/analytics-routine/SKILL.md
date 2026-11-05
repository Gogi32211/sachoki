---
name: analytics-routine
description: The Analytics Center's daily routine (agent A1, "chief analyst") — read last night's analytics report (belief moves with the reason, factor weather, tournament champion, discovery survivors, drift / forward-read / health alerts) and write the user a short Georgian summary that decides which alerts matter. Use every morning after the nightly run, or whenever the user asks "what changed in analytics", "რა შეიცვალა ანალიტიკაში", "ანალიტიკის რეპორტი", "что нового в аналитике", or opens the 🏠 tab and wants it explained.
---

# analytics-routine (A1)

Numbers come only from files — never compute or round them in prose.

1. Build or read today's report (light, ~10 s):
   ```bash
   cd backend && .venv/bin/python -m analytics.cli report            # add --rebuild to recompute now
   ```
   It is also at `reports/analytics/daily_<date>.md|json` and in the app: 🔬 Analytics → 🏠 მთავარი.
2. Triage the alerts:
   - `contract … FAIL`, `node … failed`, or the 1H/4H gate → hand over to **data-heal** (A2). Do not analyse on a failed store.
   - `forward read DUE` → hand over to **sealed-study** (A6). The read happens ONCE, with the sealed script.
   - `drift: <signal> worse/better than believed` → a research queue item. Run **why-explainer** on it if it is a Brain edge.
     Never change a rule from a drift alert.
3. Write the summary in Georgian:
   - Lead with what changed and why: belief moves (and whether the factor explains them), factor weather (RS / momentum percentile).
   - Then alerts with the hand-over you made, and anything the user must decide.
   - At most 12 lines.

**Forbidden:** touching the Brain, the live gates or any sealed study. Never treat a drift alert as a verdict.

## Agents behind the skills (docs/analytics_brain_architecture.html, #agents)
- A1 analytics-routine
- A2 data-heal (+ data-contract-check)
- A3 combo-query
- A4 discovery-batch
- A5 candidate-audit (+ quant-study)
- A6 sealed-study
- A7 forecaster-tournament
- A8 why-explainer, date-diff
- A9 brain-proposal
