# Z4_T9_SEQ_V1 — 0/2 NULL: the T9 after a Z4 adds nothing, and waiting for it is no better than entering at the Z4

Seal `811c511fdf56d9d4`. Z4 with EDGE + A ≥ 20, then the first T9 within 3 bars (1,685 events, 723 tickers, 880 days; 27 % of such Z4 bars are followed by a T9). M = market excess, next open, Book exit;
day + cell effects removed. The sample is small: the CIs are ±1 pp wide, so only an effect of about +1 pp or more could have been seen.

| | MINE | VERIFY | HOLDOUT 2021-07 → | pooled MINE+VERIFY (95 % CI) | verdict |
|---|---|---|---|---|---|
| **H1** T9 after Z4 vs ordinary T9 (n 616 / 709 / 324) | +0.11 | −0.25 | +0.17 | **−0.08** (−0.73 … +0.53) | NULL — first-test STOP (needed +0.19) |
| **H2** T9 after Z4 vs entering at the Z4 bar | −0.04 | **−0.72** (−1.86 … +0.25) | −0.25 | **−0.40** (−1.12 … +0.28) | NULL — STOP |

- Raw M of the arm: +0.66 / +0.55 / +1.07 — the level of the Z4 + EDGE + A base, not of the sequence. The Z4 bar itself earns the same (+0.67 / +0.68 / +1.07); waiting for the T9 costs a little (−0.4 pp).
- Descriptive: the Z4B bar itself vs ordinary T9: +0.31 pp (−0.01 … +0.61), VERIFY +0.46 (+0.05 … +0.91) — the base's level again (and CODE_EDGE_A_V1 showed the code adds nothing to it).
- By price band: no repeated sign (VERIFY −0.15 / −0.16, HOLDOUT −0.34 / +0.76).

Conclusion: Z4 → T9 is a description (it happens in 27 % of the Z4 bars) with no money in it beyond the base. Same answer as every other sequence study. No live rule changed.
