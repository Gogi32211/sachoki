# WICKFLIP2W_V1 — sealed 2026-11-28 (Protocol v3, k = 3, α = 0.0167)

**Question.** On stocks not used in today's descriptive runs, does a 2W upper-wick run followed by a lower-wick flip, inside a tight
1D accumulation, beat the same-day market over 20 days, and beat accumulation alone? Does a non-flipping upper-wick run lag?

**Universe (TEST).** Book21.ok rows outside that day's liquid-500 and outside today's S&P 500 list (never measured today).

**Definitions (2W bars, stamped on the bar's last trading day, entry next open).**
- U = upper wick ≥ 30 % of range and ≥ 1.5 × lower wick; RUN = ≥ 3 U among the 4 previous 2W bars.
- FLIP = lower wick ≥ 35 %, upper ≤ 10 %, lower wick ≥ 0.25 × ATR14 (2W).
- ACC2 = 25-day range ≤ 20 % and ≥ 3 Z-absorption days (Z1/Z1G/Z2/Z2G/Z5/Z10/Z11) with low ≤ 1.06 × the 25-day low.

**Hypotheses.** H1 E∧ACC2 M20 vs same-day TEST mean (+) · H2 E∧ACC2 minus same-day ACC2-without-E (+) · H3 RUN∧¬FLIP M20 (−).

**First test.** MINE 2004-12: side × mean < +0.19 → STOP (final for that hypothesis).

**Bar.** SUPPORTED = pooled MINE+VERIFY ≥ +0.19, block bound beyond 0 at α, VERIFY on the claimed side, ≥ 200 days, ≥ 100 tickers.
WEAK = ≥ +0.095 and day bound beyond 0. Else NULL. HOLDOUT 2022-26 descriptive.

**Honesty.** The arm is the best of ~64 descriptive cells on the liquid-500 (2W E∧ACC2 +0.80, median +0.96, 12/18), chosen with a
post-hoc tight ACC2; 1W (+0.15) and 1M (−0.39) did not repeat it. A NULL is the expected outcome.
