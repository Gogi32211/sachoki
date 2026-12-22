# RTH_VOL10_V1: 0/2, both NULL (seal c11493ee2c30f362)

A3 is the excess over the matched cell (date × price band × ATR quintile × $-volume quintile) in pp, measured with the Book21 exit and entry at the next open.

| test | MINE 22-24 | VERIFY 25 | HOLDOUT 26 | pooled | block bound | years + | verdict |
|---|---:|---:|---:|---:|---:|---:|---|
| H1 RTH ≥ 10× (booster) | +0.59 | +0.46 | −3.07 | +0.01 | −1.41 | 2/5 | NULL |
| H2 AH-dependent V×10 (veto) | −0.87 | +0.14 (n 42) | −0.82 (n 38) | −0.76 | +0.33 | 4/5 neg | NULL |

## H1 bands (pooled A3)
| band | 5–10× | 10–20× | 20–50× | 50–100× | 100×+ |
|---|---:|---:|---:|---:|---:|
| A3 | −0.01 | −0.38 | +2.34 | −0.66 | −2.17 |

The 20–50× band is not a plateau. Its pooled value rests on VERIFY's +12.8 (n 143), a tail: the raw median there is +0.31.

## Other comparisons (pooled A3)
| arm | pooled A3 |
|---|---:|
| existing all-session V×10 | +0.04 |
| RTH-confirmed V×10 | +0.14 |
| AH-dependent V×10 | −0.76 |

The gap between RTH-confirmed and AH-dependent is about 0.9 pp. It points the way the paste expected, but it is not significant: AH-dependent has only 385 events on 154 days.

## Notes
- **Join rate:** 96–97.5 % in every year.
- **Survivor split (H1 arm):** listed names (B) −0.46, delisted names (C) +0.82.
- **The 2026 drop** (−3.1) dominates the HOLDOUT window.
