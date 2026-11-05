# STOP_MAP_V1 — sealed 2026-11-05

**Question.** Does a stop chosen per setup (H1) or per ATR quintile (H2) on 2004-12 beat the one uniform Book exit on
2013-21 trades? Uniform exit changes are already closed (EXIT_COMPARE, STOP_ATR, EXIT_HIGHVOL, EXIT_WIDE, RR21/31);
what is untested is heterogeneity.

**Variants (same entry, 60 bars).** BOOK (−15 % + ATR×12 trail) · F5 / F8 / F10 (tighter hard stop) · F20 / F25 (wider
stop and trail floor) · NONE (time exit only) · ATR2 / ATR3 (hard stop 2-3 × ATR) · BE1 (break-even after +1 ATR) ·
CH3 (chandelier 3 × ATR from the highest close).

**Unit.** x = R_variant − R_BOOK on the same trade, pp. 30 historical Edge setups.

**Selection on MINE 2004-12 only.** Per setup (≥ 300 trades) or per ATR quintile: the best variant if it beats BOOK by
≥ +0.25 pp, else BOOK. Written before VERIFY is computed.

**Test on VERIFY 2013-21.** k = 2, α 0.025 each. First test: VERIFY mean < +0.15 → STOP. SUPPORTED (VERIFY only)
= ≥ +0.5 pp, block bound > 0, ≥ 6/9 years, year share ≤ 0.25, ≥ 200 days. WEAK = ≥ +0.3 with day bound > 0.

**Descriptive.** Full stop map, stop-outs, win %, hold, return per hold day, ATR / price bands, market-wide 2 % sample,
years, 2022-26 on prod codes.

**If supported.** A proposal for the user's ✅. Nothing changes before.
