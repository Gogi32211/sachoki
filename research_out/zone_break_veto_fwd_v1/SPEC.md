# ZONE_BREAK_VETO_FWD_V1 — sealed forward test of the HV-zone breakout veto (2026-11-30)

**Origin and data.**
- Origin: the descriptive discovery ZONE_BREAK_FEATURES_V1, which saw 2004-26. Only forward data is clean.
- Detector and flags are frozen in `detect.py`; `read.py` asserts both sha256 hashes.
- Node N6.5 writes a nightly snapshot of the breakouts and their flags. It is append-only and hash-chained.

**Breakout.**
- The trigger bar has volume ≥ 3 × avg20 and lies within the last 120 bars.
- All closes since the trigger stayed ≤ the zone top, and at least 6 bars passed.
- The breakout is the first close above the top.

**Flags (cuts from MINE 2004-12).**

| Flag | Condition |
|---|---|
| WIDE | zone width > 11.48 % of price |
| PRICE | close ≥ $89 |
| EXT | close > 2.71 % above the zone top |
| VETO | any of the three |

**Measure.**
- h20 market-excess M: entry at the next open, exit 20 bars later, minus the same-day mean of eligible bars.
- Paired daily series: mean M of no-flag breakouts − mean M of flag breakouts, on days that have both.

**Tests.** k = 4, α 0.05/4 one-sided, block bootstrap (mean block 20 days). H0 (MAIN) = union, H1 = WIDE, H2 = PRICE, H3 = EXT.

**First test.** STOP (NULL) if the delta is ≤ 0.

**Bar.**
- **SUPPORTED:** delta ≥ +0.19, block bound > 0, ≥ 200 shared days, and both 12-month halves > 0.
- **WEAK:** delta ≥ +0.095 and day bound > 0.
- **NULL:** anything else.

**Windows.**
- Fire days: 2026-12-01 → 2028-11-30.
- Interim on or after 2028-01-10: descriptive.
- **Final ONCE on or after 2029-01-08.**

**Power.**
- If the effect is at the 2004-21 level (+1.4): P(SUPPORTED) ≈ 0.43.
- If it is at the 2022-26 level (+5.7): ≈ 1.0.
- **A NULL does not show the veto fails.**

**Decision.**
- H0 SUPPORTED → a ⛔ breakout chip and a Brain proposal for the user's ✅.
- Nothing changes automatically.
