# HOLD_HORIZON_V1 — RESULT: 0/2 (both first-test STOP) — the 60-bar time stop stays   seal 5f813435f2d092cf

Same 1.96 M edge-book entries (2004-21), same 15 % stop + ATR×12 trail; only the time stop changes. T = 60 reproduces Book60 exactly.

| | MINE 2004-12 | VERIFY 2013-21 | pooled | verdict |
|---|---|---|---|---|
| H1 Δ per trade 120 − 60 | +0.02 → STOP | +0.10 | +0.07 (block −0.02, 12/18) | NULL |
| H2 Δ per trade 250 − 60 | +0.10 → STOP | +0.14 | +0.12 (block −0.03, 12/18) | NULL |

| per window | M60 | M120 | M250 | bars held 60/120/250 | excess per 60 slot-days 60 / 120 / 250 | raw median 60 / 120 / 250 |
|---|---|---|---|---|---|---|
| MINE | +0.24 | +0.26 | +0.34 | 49 / 84 / 138 | **0.29** / 0.19 / 0.15 | −0.2 / −3.9 / −15.2 |
| VERIFY | +0.02 | +0.13 | +0.16 | 51 / 89 / 149 | 0.03 / **0.09** / 0.06 | +0.4 / −1.2 / −10.0 |

- A longer time stop adds only +0.02..+0.14 pp per trade while holding 1.7-3× longer; per slot-day it is worse in MINE and only
  marginally better in VERIFY. The median trade gets much worse (more trades reach the 15 % stop or the trail).
- 70 % of trades are still open at bar 60 — the time stop does bind, it just does not cost much.
- Descriptive (post-hoc): 🧊Coil-Floor Δ250 +0.93 per trade with flat slot efficiency (0.60 / 0.59 / 0.59); Zone-Retest-DiT +0.81 (0.43 →
  0.46); 🏆RS +0.46 but efficiency falls (0.40 → 0.33); G3→L46 🕐 and RTB-Base lose. A per-setup longer stop for Coil-Floor is a candidate
  only (needs its own sealed / forward test).
