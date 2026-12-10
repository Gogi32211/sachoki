# CF_LH1_V1 — 1/1 SUPPORTED by the v3 bar, but tail-driven and no filter value beyond Coil-Floor itself

Seal d120de0e0d02d0a8 (spec commit d4818216). The universe was untouched: outside that day's liquid-500 and outside today's S&P 500.
It holds 254,415 LH1 confirmations, 7,765 of them with 🧊CF in (pivot, conf]. The measure is h20 from the next open.
PC = M − the same-cell base mean M, where M is the move vs the same-day market and the cell is s1 × dist × size × fine distance to the HH.
The seam guard removed 2.0 % of events.

| | MINE 2004-12 | VERIFY 2013-21 | pooled 2004-21 | block bound (α 0.05) | day bound | years | HOLDOUT 2022-26 | verdict |
|---|---|---|---|---|---|---|---|---|
| H1 CF ∧ LH1 − LH1 without CF | +0.299 (med +0.12) | +0.474 (med +0.16) | **+0.385** (med +0.13) | **+0.062** | +0.147 | 9/18 | +0.679 | **SUPPORTED** (eras 2004-07, 2013-17) |

- **Size.** 6,181 events, 1,732 days, 2,681 tickers. Raw h20 +1.44 % (median +1.96), 58.8 % up. A2 +0.48.
- **Eras.**

  | era | M | state |
  |---|---|---|
  | 2004-07 | +0.68 | works |
  | 2008-12 | −0.02 | flat |
  | 2013-17 | +0.60 | works |
  | 2018-21 | +0.29 | flat |

- **Price bands.**

  | window | <21 | 21-89 | ≥89 |
  |---|---|---|---|
  | MINE | +0.36 | +0.36 | −0.60 |
  | VERIFY | +0.53 | +0.38 | +0.91 |

## Caveats — why this is not a new filter
1. **Tail.** With the top-20 tickers removed, MINE is +0.002 and VERIFY +0.178. The medians are +0.12 / +0.16. The effect sits in a few names.
2. **Fama-MacBeth** (daily cross-section, continuous controls refd / dist / size / s1): b +0.15, NW t 0.81. MINE +0.41 (t 1.18), VERIFY −0.02, 11/23 years. Not confirmed.
3. **It is Coil-Floor's own edge, not the LH1 context.**
   - Every TEST Coil-Floor bought at its own fire earns vs the market +0.34 / +0.51 / +1.27.
   - CF ∧ LH1 earns +0.51 / +0.58 / +0.98, against LH1 without CF at +0.18 / +0.13 / +0.43.
   - So LH1 adds +0.17 / +0.07 / −0.29 to Coil-Floor in general. That is no filter.
4. **Control.** Other Edge fires (no CF) in the same window vs no-Edge LH1: +0.18 / +0.07 / +0.63. CF vs no-Edge LH1: +0.22 / +0.50 / +0.96.
5. **Horizons.**
   - h5: +0.25 / +0.05 / +0.39.
   - h10: +0.28 / +0.06 / +0.47.
   - Book60: +0.21 / +1.06 / +0.99, with negative medians (−1.16 / −0.33 / −1.16), i.e. a tail.
6. **Liquid-500 (seen).** h20 +0.15 / +0.88 / +0.06; Book60 +0.52 / +1.57 / +0.93.
7. **Without the seam guard:** +0.30 / +0.46 / +1.19.
8. **Forward power.** MDE 1.43 pp at 250 days and 1.01 pp at 500 days, so a forward read could not see a 0.4 pp effect.

**Decision:** no Brain / gate / chip change. Coil-Floor works about equally after a lower high and anywhere else. The 🛤 LH1 context is not a Coil-Floor filter.
