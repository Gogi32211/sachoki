# ZRT_BOX_V1 — H1 WEAK, H2 NULL (not a forward candidate)

Seal 89b2a80cdc8f3dfc (spec commit 38178b5). Lake A_book60.
- Fires: EDGE:Zone-Retest (2004-21) and EDGEP:ZRT (2022-26).
- boxL = 📦 BOX (L = 40) lower third; base = ZR fires outside any box.

| | MINE 04-12 | VERIFY 13-21 | HOLDOUT 22-26 | pooled | bound | yrs + | label |
|---|---|---|---|---|---|---|---|
| H1 ZR∧boxL − same-month ZR∧nobox | +0.64 | +0.80 | +1.27 | +0.72 | block +0.04 / day +0.30 | 13/18 | **WEAK** (max year share 0.28 > 0.25) |
| H2 FMB b (dd60/ret60/RSI/band/ATR) | +0.26 (t 0.4) | +0.69 (t 1.2) | +0.95 (t 1.0) | +0.49 (t 1.1) | — | 13/23 | NULL |

**Raw.**

| arm | MINE / VERIFY / HOLDOUT | medians |
|---|---|---|
| ZR all | +0.27 / −0.08 / +0.19 | −1.1 / −1.0 / −1.9 |
| boxL | +1.07 / +0.77 / +1.33 | **−2.2 / −1.7 / −2.5** |
| boxU | +0.42 / +0.57 / +0.69 | −0.6 / −0.5 / −0.1 |

**Reading.**
- **Higher mean, lower median.** Top-20 tickers removed gives +0.14. The box lower third makes Zone-Retest a fatter-tailed lottery, not a more reliable trade.
- **Same tail story in the splits.** The direction holds on L = 30 (+0.52 / +1.06 / +0.75) and L = 50 (+0.59 / +0.57 / +0.24), and in every price band. With the dip-profile controls it is not significant.
- **Variants are negative.** ZR-E: +0.53 / −1.68. ZRT🟢L46: −0.25 / −1.19.
- **MDE.** At 750 forward event-days the MDE is 1.97. A forward read could not decide, so none is sealed (the spec's rule).
- **App.** The 📦 tooltips now carry this result. The display stays.
