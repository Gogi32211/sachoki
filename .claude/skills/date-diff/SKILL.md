---
name: date-diff
description: Compare what the Analytics Center believed on two dates (agent A8) — the biggest moves of P(next 6 months > 0) and of the level per signal, how many newly settled fire days caused them, whether the factor (RS / momentum) explains the move, class changes, and the factor weather on both dates. Use when the user asks "what changed since <date>", "ra sheicvala", "сравни даты", "past date vs new date".
---

# date-diff (A8)

```bash
cd backend && .venv/bin/python -m analytics.cli diff 2025-03-31 2026-10-30
```
The app shows the same in 📅 თარიღების შედარება.

Rules:
- Beliefs are month-end snapshots that are point in time: a fire day counts only once its 61-bar outcome is settled. So a
  recent date reflects fires up to about 3 months before it. Say so.
- If the level moved but the factor-free level did not, the move is the factor, not the signal.
- Report in Georgian: the top moves with their reason, then the factor weather on A vs B.
