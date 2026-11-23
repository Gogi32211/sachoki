# EMA89_INTRADAY — descriptive, 1H, liquid-500, 2022-01..2026-10 → STOP (no intraday significance)

Level = daily EMA89 at the prior close (known before the open). 191k touches, 914 tickers, 1,200 days. Placebo = the same level ±0.5 ATR.

| side | hold_day EMA89 | placebo | Δ pp [90 % day CI] | rej_bar Δ | whipsaw Δ |
|---|---|---|---|---|---|
| support (from above) | 46.8 % | 47.0 % | −0.16 [−0.63, +0.39] | −0.27 | +0.24 |
| resistance (from below) | 46.1 % | 46.1 % | +0.03 [−0.50, +0.60] | −0.23 | +0.67 |

First test (Δ ≥ 3 pp) fails on both sides → STOP, 15m / 2004-21 not run (plan).
- The level behaves like any line 0.5 ATR away: same touch-bar rejection (~44-45 %), same day hold, same penetration (0.36 ATR median), same drift.
- Gap through the line → day holds on the old side only 35 % (vs 50-51 % without a gap) — but identical at the placebo levels = gap momentum, not the EMA.
- Post-hoc only (≈40 slices): resistance touched in the last 2 hours +4..+6 pp, first touch after 20+ days +1.3..+1.4 pp. Not a finding.
Files: describe.py (events), analyze.py (tables), analyze_1h.out.
