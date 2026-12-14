# ZONE_EXIT_Z42_V1 — 0/2 NULL: the zone of a Z4 / Z2 bar with EDGE + A ≥ 20 is not left differently from any other Z4 / Z2 zone

Seal `5885cf2881a1cf88`. Zone = [low, high] of the Z4 / Z2 bar; exit = the first close above / below it within 20 bars. Rows 261,757 liquid-500 Z4 / Z2 bars 2004-21
(edgeA 27,275: Z4 4,609, Z2 22,666; 1,399 tickers, 3,422 days). No 2022-26 window (EDGE hist ends 2021). Run once after a noise rehearsal
(one crash in the rehearsal — a HOLDOUT window that this study does not have — fixed before any real outcome was read).

| test | edgeA vs ordinary Z4 / Z2 (MINE+VERIFY) | difference (95 % CI) | MINE / VERIFY | verdict |
|---|---|---|---|---|
| **H1** P(up exit) | 39.9 vs 39.6 % | **+0.25 pp** (−0.27 … +0.75) | +0.2 / +0.3 | NULL — first-test STOP (needed +5) |
| **H2** M of the entry after an UP exit | +0.16 vs +0.03 % | **−0.00 pp** (−0.22 … +0.20) | +0.01 / −0.02 | NULL — STOP (needed +0.19) |

## The zone profile (descriptive)
| | exits found | up exit | exit on the next bar | median bars | false break up / down |
|---|---|---|---|---|---|
| edgeA | 99.7 % | 39.9 % | 47.8 % | 2 | 48 % / 53 % |
| ordinary | 99.9 % | 39.6 % | 48.7 % | 2 | 47 % / 51 % |
| edgeA Z4 / Z2 | 99.4 / 99.8 % | 38.3 / 40.2 % | 44.7 / 48.5 % | 2 | 48 / 48 % · 54 / 52 % |

- A Z bar is a red bar and closes low in its own range, so 60 % of exits are DOWN — in both arms. The zone of a single signal bar is crossed within two bars (median)
  and about half of the exits are false breaks (the close is back inside within 3 bars): it is a bar, not a base.
- Per code: Z4 +0.3 pp (−0.6 … +1.2), Z2 +0.2 pp (−0.4 … +0.8) for H1; H2 +0.02 / −0.01 pp. Price bands and eras: +0.1 … +0.5 pp, all noise.
- Long after a DOWN exit (descriptive): edgeA M +0.39 / +0.48 (MINE / VERIFY) vs ordinary +0.03 / +0.38 — the edge + A ≥ 20 level again, not the exit.

Reading: the Z4 / Z2 bar + EDGE + A selects good rows (the earlier tables), but the direction the zone is left, the timing and the money after the exit do not
depend on it. The cluster family and the single-bar zone give the same answer. No live rule changed.
