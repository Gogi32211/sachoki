# ZRT_BOX_V1 — sealed 2026-11-08 (raw means seen → best label FORWARD_CANDIDATE)

**Question.** Is a Zone-Retest fire inside a 📦 BOX's lower third better than a Zone-Retest fire outside any box? Does it survive the dip-profile controls that killed BOX_LOWER_V1 H2?

**Fires.** EDGE:Zone-Retest for MINE (2004-12) and VERIFY (2013-21); EDGEP:ZRT for HOLDOUT (2022-26).

**BOX.** The app's 📦 definition at L = 40: 40-bar range 15-35 %, ≥ 90 % of closes above EMA50, EMA50 rising.
- boxL = the close is in the lower third of the box.
- nobox = no box on that bar.

**Tests (k = 2, α = 0.025).**
- **H1:** A(ZR ∧ boxL) − the same-month mean A(ZR ∧ nobox) > 0.
- **H2:** daily Fama-MacBeth on ZR rows only: A ~ boxL + dd60, ret60, RSI, band, ATR; b > 0.

**First test.** If H1 MINE < +0.25, STOP.

**Bar.**
- **FORWARD_CANDIDATE:**
  - H1: verdict_v2 standard AND all 3 windows > 0.
  - H2: b ≥ +0.5, t ≥ 1.96, b > 0 in each window.
- **WEAK:** ≥ +0.3.
- If both are FORWARD_CANDIDATE, a separate forward read is sealed.

**Descriptive.**
- ZR in the box's middle / upper third.
- Medians; top-20 removed; L = 30 / 50.
- Years, SPY regime, price bands.
- ZR-E and ZRT🟢L46 variants; MDE.
