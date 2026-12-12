# BOX_RETEST_PATH_V1 — 0/1 NULL (seal 9ee98ca9df775de6, first test STOP)

**After the app's ▭ zone breaks up, buying the retest of the ceiling is no better than buying the break. Nothing between the break
and the retest tells a good retest from a bad one.**

## Data
- 22,939 drawn up-exits of the 🧩 ▭ box, on liquid-500 days, 2004-01 … 2026-09, across 1,863 tickers.
- Outcome after the exit: RETEST 54 %, NONE 31 %, FAIL 14 %.
- A retest comes a median 4 bars after the exit (75 % ≤ 7 bars).

## Entries, same events, 2004-21 (descriptive)
| entry | n | raw mean | raw median | win % | vs market |
|---|---|---|---|---|---|
| E1 exit bar → next open | 17,911 | +1.35 | +0.93 | 53.2 | **+0.08** |
| E2 retest bar → next open | 9,671 | +1.37 | +0.96 | 53.1 | **−0.04** |
| E3 close above the retest high (≤ 5 b) | 5,281 | +1.18 | +0.92 | 52.6 | −0.11 |
| E4 close above the exit-bar high | 5,382 | +0.88 | +0.49 | 51.5 | −0.21 |
| E2L resting limit at ceiling + ¼ ATR (incl. failed fills) | 12,253 | +1.61 | +1.11 | 53.4 | (+0.41, fill-day clock) |

- E2L is +0.26 raw above E1 over 2004-21: MINE +0.08, VERIFY +0.43.
- In HOLDOUT it is −0.43 (+0.55 vs +0.98). Not reliable; the clock is not matched.

## Retest − break (descriptive; the question was already tested as BASE_RETEST_HIST_V1 H3)
| | MINE | VERIFY | HOLDOUT | 2004-21 | years |
|---|---|---|---|---|---|
| E2 − E1 | −0.31 | +0.10 | −0.55 | −0.12 (block −0.36) | 8/18 |

- On the app's ▭ detector the +0.32 WEAK of the Bases detector does not show up.

## H2 (sealed, α 0.05)
- **Selection:** the best MINE combination out of 2,328 conditions is "break bar carries CISD C+−− ∧ v4 _ci_ms". It scores +2.73.
- **First test:** the placebo p95 is +3.39 (median +2.39), so the score is the maximum of noise → STOP.
- **VERIFY:** +0.62, block bound −0.61.
- **Verdict: NULL.**

## Why
- **Buying the exit, split by what happened next** (hindsight lens):

  | what happened next | vs market |
  |---|---|
  | ran away without a retest | +4.71 |
  | retested | −1.37 |
  | failed | −4.63 |

  Waiting for a retest drops the failures and the runaways together.
- **Good vs bad retests** (top vs bottom third, 3,224 each, raw +15.7 % vs −11.0 %) are nearly identical at the retest close:

  | feature | good | bad |
  |---|---|---|
  | box height | 13.8 % | 15.4 % |
  | box length | 112 bars | 100 bars |
  | break volume | 1.20× | 1.26× |
  | break RSI | 67.3 | 67.1 |
  | pullback bars | 4 | 4 |
  | retest volume | 0.95× | 0.95× |
  | RS intact | 71 % | 69 % |
  | SPY up | 88 % | 84 % |

- **Same small hints as TL_RETEST_V1** (post-hoc, small, never tested):
  - ▽△ rev on the retest bar is more common in good retests: 5.6 % vs 3.4 %.
  - BUY 40-59 during the pullback is more common in bad ones: 11.7 % vs 7.7 %.
  - VOL7 ◆+3 on the break bar is more common in bad ones: 6.0 % vs 4.1 %.
- **Eras (E2 vs market):**

  | era | vs market |
  |---|---|
  | 2004-07 | +0.14 |
  | 2008-12 | −0.73 |
  | 2013-17 | +0.30 |
  | 2018-21 | +0.29 |
  | HOLDOUT 2022-26 | +0.65, but raw median −1.95 % |

- **Examples:** examples_good.png and examples_bad.png, 6 + 6 from HOLDOUT, picked at random by seed.
