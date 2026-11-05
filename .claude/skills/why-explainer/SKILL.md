---
name: why-explainer
description: Explain WHY a validated signal works on some fires and fails on others, and why ONE fire looks good or bad (agent A8) — replicated helper / hurter contexts (interaction on A_idio, 2004-08 + ≥ 5/7 validate folds + FDR), failure types (SHAP clusters of failed fires) and a one-fire breakdown. Use when the user asks "why did X fail", "რატომ არ იმუშავა", "почему не сработал", "what makes Coil-Floor better", or for a drift alert on a Brain edge.
---

# why-explainer (A8)

```bash
cd backend && .venv/bin/python -m analytics.cli why "EDGE:🧊Coil-Floor"                    # the card
cd backend && .venv/bin/python -m analytics.cli why "EDGE:🧊Coil-Floor" AAPL 2024-05-01     # one fire
cd backend && .venv/bin/python -m analytics.n44_why "EDGE:<setup>"                         # (re)build one card, ~30 s
```

Rules:
- **Only replicated contexts may appear in an explanation.** If none replicated, say "ახსნა არ არის". Never invent a
  reason from an unreplicated context or from the chart.
- **Failure types without a rule are noise.** In 2026-11 the largest Coil-Floor type (57 %) had no replicated context.
- **A card is descriptive.** Turning a hurter into a gate needs a sealed study (A6) and the user's ✅.
- **Report in Georgian:**
  - the signal level (A and A_idio);
  - helpers and hurters with fold agreement;
  - failure types with share and replication;
  - for one fire: base + contributions + nearest type.
