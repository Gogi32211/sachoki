# E1_NEG_V1 — 1/2: H1 SUPPORTED (lag) · H2 STOP (no veto value)

**Seal:** a9c24f6684e88e39

**Event.** E1NEG = earnings reaction ≤ −2.95 ATR vs SPY. 8,938 events.

| test | MINE 2004-12 | VERIFY 2013-21 | pooled | upper block bound | years negative | HOLDOUT 2022-26 | verdict |
|---|---|---|---|---|---|---|---|
| **H1** buy after E1NEG vs market | **−0.95** (median −2.95, top-20 removed −1.66) | **−0.25** (median −1.43, top-20 removed −0.71) | **−0.48** | **−0.014** | 14/18 | −0.04 (median −4.19) | **SUPPORTED** (thin) |
| H2 Edge fires ≤ 60 sessions after E1NEG − same-day Edge fires | −0.06 | +0.19 | +0.11 | +0.38 | 8/18 | −0.41 | STOP |

## Notes

- **H1 holds without the extremes.** The lag survives removing the top-20 tickers. The median is −1.4..−4.2 in every window.
- **H1 shrinks under ATR matching.** A2 is −0.36 / −0.05, so part of the lag is the volatility cell.
- **H1 is thin.** The bound clears 0 only just, and HOLDOUT ≈ 0 on the mean (median −4.2).
- **By report timing:** AMC −2.03, BMO −0.04.
- **Report-less negative shocks are inconsistent:** +0.38 / −0.88 / −1.85.
- **H2: no Brain veto.** Edge setups firing after a bad report do not lag the other Edge fires: 1-20 sessions −0.15, 21-60 sessions +0.32. Against the market they are positive (+0.19 / +0.31 / +0.27).

**Conclusion.** Buying the stock right after a big negative reaction is a mild, mostly median-level lag. The Brain's own setups are unaffected, so no gate is proposed.
