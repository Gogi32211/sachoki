# TV_IDEAS_V1 — DESCRIPTIVE (2026-12-01), 3 untested ideas from the TradingView review

Entry open t+1, plain win/loss (no Book), vs-mkt = minus the same-day mean of all eligible bars; h20 shown. Market-down day = SPY & IWM
both ≤ −0.3 % (1,476 of 5,843 days). Compare each market-down signal with "all bars, mkt-down day" (same days).

| signal | liquid 2004-21 vs mkt | liquid 2022-26 | full 2004-21 | full 2022-26 | yrs>0 liquid / full |
|---|---|---|---|---|---|
| all bars, mkt-down day (base) | +0.08 | +0.51 | −0.00 | −0.00 | 10/23 · 0/23 |
| SA absorbed (heavy vol, flat, RSI ≤ 50) | +0.26 | +0.24 | +0.16 | +0.03 | 14/23 · 13/23 |
| RS: up ≥ 0.5 % on a mkt-down day | **−0.35** | +0.09 | **−0.38** | **−0.58** | 8/23 · **1/23** |
| RS+ (RS + heavy vol) | **−0.45** | +0.02 | **−0.48** | **−1.36** | 8/23 · **1/23** |
| AVWAP(last 5-bar low) × EMA34 cross | +0.04 (all +0.04) | +0.55 (all +0.53) | −0.01 | −0.07 | 14/23 · 9/23 |
| TD buy setup 9 | +0.17 (all +0.04) | +0.72 (all +0.53) | +0.09 | +0.06 | 17/23 · 15/23 |
| TD countdown 13 | +0.08 | +0.91 | −0.04 | −0.12 | 16/23 · 9/23 |

- The Pine idea "strength on a market-down day = demand" is REVERSED: names that rally while SPY & IWM fall lag for 20 days
  (full universe 1/23 years positive; 2022-26 RS+ PF 0.80). Fits "fade strength". Probably the generic 1-day reversal — needs a
  control (same ret1-vs-market on other days) before any veto claim. Post-hoc.
- SA absorbed: small (+0.18 over base 2004-21) and flips in 2022-26 liquid (−0.27). AVWAP × EMA34 = nothing. TD9: small +0.1-0.2,
  a dip proxy. Nothing ≥ the +0.19 bar consistently except the RS reversal.
