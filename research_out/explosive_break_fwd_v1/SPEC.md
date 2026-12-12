# EXPLOSIVE_BREAK_FWD_V1 — forward read of the "explosive" ▭ exit rule on liquid-500 (sealed 2026-12-13, k = 1)

This is line 5 of the plan the user approved for EXPLOSIVE_BREAK_V1. The liquid-500 history 2004-26 was already examined, so the rule
can only be tested there going forward.

- **Events:** drawn ▭ up exits on liquid-500 days, 2026-12-14 … 2027-12-31. Liquidity rank is taken among the lake's eligible rows.
- **Detector:** `box_causal` on the ticker's full lake history.
- **Arm:** explosive = close ≥ 1.4 ATR above the ceiling and volume ≥ 1.5× the previous 20-day average.
- **Base:** the other up exits.
- **Outcome:** the lake's R_book60, which is the same exit as Book21. Market excess = R minus the same-day mean of eligible rows.
- **Read:** once, not before **2028-04-03**: `backend/.venv/bin/python research_out/explosive_break_fwd_v1/read.py <seal16>`.
- **CONFIRMED** needs all of:
  - D ≥ +0.5;
  - raw D > 0;
  - block bound > 0 at α 0.05;
  - ≥ 100 explosive events.
- **WEAK:** D ≥ +0.25 and day bound > 0.
- **NULL** otherwise. The read is likely underpowered, so a NULL is not a refutation.
