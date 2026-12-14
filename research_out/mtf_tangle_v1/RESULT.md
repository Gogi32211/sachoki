# MTF_TANGLE_V1 — 0/3: K0 and SMX lose to same-day matched stocks after 2012; no EMA-tangle combination passes 2004-12

Seal `8d47578a2b6ad60c` (k = 3, α 0.0167). First 20-year read of the user's multi-timeframe EMA scripts (1412_SMX, 0912_RGTI) as ported in the app (K0, SMX),
on EOD snapshots of the 15m / 1H / 4H stores, joined to Book21 (market excess, entry next open, Book exit) and compared with covered stocks of the same day, ATR quintile and price band.

| | 2004-12 | 2013-21 | 2022-26 (descr.) | pooled 2004-21 | years + | verdict |
|---|---|---|---|---|---|---|
| H1 K0 (86,701 / 97,200 / 41,313 episodes) | +0.30 (CI +0.07 … +0.52) | **−0.55** (CI −0.75 … −0.34) | **−0.40** (CI −0.75 … −0.05) | −0.15, block −0.44 | 8/18 | **NULL** |
| H2 SMX | +0.21 (CI −0.04 … +0.47) | **−0.42** (CI −0.66 … −0.18) | −0.37 | −0.11, block −0.39 | 7/18 | **NULL** |
| H3 EMA-tangle grid (EMA 9/20/34/50/89/200, 27 combos) | no combo with ≥ 2,000 episodes positive in both 2004-08 and 2009-12 (best +0.09) | — | — | — | — | **STOP** |

- Eras: K0 works 2008-12 (+0.62), against 2013-17 (−0.54) and 2018-21 (−0.55); SMX the same shape. Medians −1.9 … −2.3 %; win 47 %.
- Raw 60 d after a K0 episode +1.46 % (up 54.5 %) vs +1.65 % (up 55.0 %) for all covered rows; SMX +1.56 %.
- The app note "pays Apr-Jun + Sep-Nov, dies Dec-Mar" is reversed on 20 years: K0 Dec-Mar +0.34, rest −0.35 (descriptive).
- The July 2026 5-year numbers (K0 +1.74 / SMX +1.52 per trade vs a +0.83 baseline) were raw path-sim returns without a same-day control; in market-excess terms 2022-26 is negative.
- Parity with the app's marks (2022-09..2026-10): CVX K0 36/37, SMX 8/8; AAPL 26/30, 9/10; NVDA 9/20, 1/4 (missed days = re-warm after splits / early prod store).

Consequence for the app (user's decision, nothing changed): the Edge-board MTF-EMA section scores K0 80 and SMX 78 — the top of its scale — on evidence that does not hold;
the K0 / SMX chips and chart marks are display only.
