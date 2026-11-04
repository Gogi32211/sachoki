# DECAY_V1 — 0/2 STOP (seal ca212fb0d1b97cb4)

Walk-forward over 44 setups, 11 decision years (MINE 2009-13, VERIFY 2015-20), 484 setup-decisions.

| | MINE | VERIFY | pooled | placebo p | years | verdict |
|---|---|---|---|---|---|---|
| H1 IC trailing 5-year slope → next 2 years | +0.004 (first test needs +0.05) | −0.113 | −0.06 | 0.91 | 4/11 | STOP |
| H2 bottom-slope tercile − rest | −0.10 | +0.12 | +0.02 | 0.60 | | STOP |

- A setup's slow trend does NOT forecast its next two years; in VERIFY the sign is even reversed (decaying setups recover).
- Descriptive (post-hoc): the trailing 5-year LEVEL ranks setups for the next two years (mean IC +0.20) — good setups stay
  relatively good; the slope adds nothing once the level is known (residual IC −0.04). I.e. long-run quality is persistent,
  trends in it are not.
- Out-of-sample case 2022-26 (prod fires): ZRT🟢L46 trailing slope −0.28 → 2022-26 −0.00 (0.76 / 0.65 / −0.69 / −0.80 / 0.20);
  ⚡G3-Abs slope −0.63 → 2022-26 **+0.42** (1.85 / 0.38 / −0.97 / 0.65 / 0.22) — the "decay" did not continue. No reason to cut
  zrt_l46 or g3abs on their trend; nothing changes in the Brain.
