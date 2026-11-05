---
name: forecaster-tournament
description: Read and explain the Analytics Center forecaster tournament (agent A7) — six walk-forward forecasters of each signal's next-6-months level (static, Kalman, SPY regime, factor ridge, LightGBM context, ensemble), Diebold-Mariano vs Kalman, calibration (ECE) and the champion whose probability the 🌦 tab shows. Use when the user asks "which forecaster wins", "turniri", "турнир", "how reliable is P(6m>0)", or after the nightly rebuild.
---

# forecaster-tournament (A7)

```bash
cd backend && .venv/bin/python -m analytics.cli tournament       # leaderboard + champion note
cd backend && .venv/bin/python -m analytics.n52_tournament       # rebuild (heavy-ish, ~2 min; nightly node does it)
```

Reading rules:
- **The champion** is the best 2017-26 log-score with DM p < 0.05 vs Kalman. Also report whether it survives the 5-way
  Bonferroni. In 2026-11 it did not: the ensemble had p 0.034, so it is fragile.
- **Calibration:** ECE ≤ 0.03 on the recalibrated probability is the target. Brier ≈ 0.24 means almost no directional skill.
  Say so: the gain is honest probabilities, not foresight.
- **Never promote a challenger** on one good year. Promotion follows the DM rule only, and it changes the display, not the
  Brain.
