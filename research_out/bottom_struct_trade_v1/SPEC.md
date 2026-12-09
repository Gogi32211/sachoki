# BOTTOM_STRUCT_TRADE_V1 — sealed spec (human version of spec.json)

The setup measured with its OWN trade, not Book60 (user: "isev 60 dgiani bookit? … tavidan shevamowmot sxva logikit").

**Trade.** After a deep low (typed LL, lowest of 120 bars, ≤ 75 % of the 250-bar high), at the confirmation of the HL1 that follows:
entry next open (+0.15 % cost), **stop 0.1 ATR under the low**, **target max(last swing high, low + 4 ATR)**, 120 bars; gaps exit at the
open, stop first on a bar that hits both, time-out at the last close (−0.15 %). No trade when the open is already beyond S or T.
Result in **R** (risk = entry − stop) and %.

**Tests (k = 3, α = 0.0167).**
- **A (new):** setup R − placebo R, paired per event. Placebo = 5 same-day trades in other names of the same price band and ATR
  quintile, stop and target at the event's distances in ATR units. SUPPORTED: MINE (2004-12) and VERIFY (2013-21) each ≥ +0.10 R with
  the block bound above 0, and ≥ 12/18 years positive; WEAK: both ≥ +0.05 with bounds above 0.
- **H1 / H2 (in-sample by construction):** orderly recovery (PHYS K0 + M1) +, RSI lowest quintile on the HL1 bar −, compared inside
  price-position terciles; ≥ +0.10 / ≤ −0.10 R with bounds in both windows → IN-SAMPLE SUPPORTED, never a live change.

HOLDOUT 2022-26 reported. Book60, raw 20/60/120-bar returns, win / stop / time-out rates, bands, liquid-500, eras, years beside.
