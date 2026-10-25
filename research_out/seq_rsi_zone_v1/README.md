# SEQ_RSI_ZONE_V1 (seal abda9ccb6e7fb3ff) — INTERACTION_NULL; test 2 not run (spec)

Hypothesis (user): the same sequence pays in one RSI zone and loses in another, so pooled it cancels to 0.
Outcome zadj = Book.adj minus the mean of ALL eligible bars in the same RSI zone and window.

## Test 1 (deciding) — does the zone flip replicate?
240 sequences with enough events in BOTH RSI<35 and RSI>=65 in both windows (TZ2 89 · C2 136 · TZL2 15 · TZ3 0).
delta = effect(RSI<35) − effect(RSI>=65).

| | value |
|---|---|
| Spearman rho(delta MINE, delta VERIFY) | **0.044** (permutation p = 0.24; p95 of null 0.105) |
| by family | TZ2 0.194 (89) · C2 −0.049 (136) · TZL2 0.007 (15) |
| mean abs delta MINE / VERIFY | 1.45 / 1.48 (VERIFY deltas are as big — but point anywhere) |
| largest 20 % MINE deltas: sign kept in VERIFY | 67 % (n 48); size +3.12 → +0.41 (13 % kept) |

→ **INTERACTION_NULL** (needs rho ≥ 0.10 and p < 0.05). Sequences do differ by zone in each window, but the pattern
of differences does not carry over: it is noise of the same size. Test 2 (zone cells) was not run, per the spec.
Descriptive hint only: TZ2 alone rho 0.19 on 89 units (not a pre-registered test).

## Side finding — the RSI zone main effect itself flips between windows (Book.adj vs same-day control)
| zone | MINE 2021-23 | VERIFY 2024-26 |
|---|---|---|
| RSI < 35 | +0.31 | **−0.91** |
| 35-50 | +0.20 | +0.13 |
| 50-65 | −0.26 | +0.08 |
| RSI ≥ 65 | −0.21 | **+0.26** |
(barrier: RSI<35 −2.4 → −4.9 pp; RSI≥65 +0.2 → +2.2 pp). Plain oversold-buying was a 2021-23 effect; in 2024-26
momentum won. The book's "buy weakness" setups work through their extra conditions, not through low RSI alone.
