# LOUD_WINDOW_VETO_V1 — sealed 2026-12-13 (Protocol v3, k = 2, veto side)

**Question.** Do the Brain's live Edge fires do worse when the 10 days before the fire, the fire day included, contain a "loud" event?
- Loud events: selling climax SC, VOL7 VB2 or M4-M6 high-volume regime, G3-V gap-range, 🏛 TR BC, or an E1 earnings reaction.
- Origin: K2 of BIG_MOVE_ANATOMY_V1 — lows made with a climax start big moves 0.52-0.74× as often.

**User-approved plan:** "ki, daiwye".

**Population.** Lake Edge fires 2004-21, grouped into ~30 base families (variants merged, 🟡watch excluded).
- Only fires WITHOUT the live vol-extreme suppressor on the fire bar are kept. That suppressor kills 0.3 % of fires, and only 0.56 % of loud-window fires, so the overlap first test passed before sealing.
- 39 % of the remaining fires have a loud window.

**Measure.** For each loud fire: Book21 M2 minus the mean M2 of the same family's quiet fires in the same year × ATR quintile × price band cell.
- Families get equal total weight.
- The verdict comes from `verdict_v3`, side −1, α 0.025.
- Pooled MINE 2004-12 + VERIFY 2013-21, purged.

**Hypotheses.**
- **H1:** all families except the "loud-by-design" ones (G3-Abs, SC sequences, StopVol, and the 🌀SC / 💥vol variants).
- **H2:** the bottom / dip families only.

**First test.**
- Overlap > 80 % → STOP all (passed: 0.56 %).
- Per hypothesis, MINE mean > −0.10 → STOP.

**Bar.**
- SUPPORTED: mean ≤ −0.19, block bound < 0, ≥ 200 days, ≥ 100 tickers.
- WEAK: ≤ −0.095 and day bound < 0.

**Data contract** (check_frame on the event table, 4,343,581 rows):
- 0 duplicate (family | src | ticker, d) rows; no outcome columns; dates 2004-01-02 … 2026-12-11.
- `supp_t` is constant 0 by design (the population filter).
- The `atr_pct` warm-up WARN does not matter: cells use Book21's ATR quintile.
- The "price step > 35 %" FAIL is an artefact. Rows are fires, not consecutive bars, so steps between fires months apart are normal. Bar-level seams are handled by the seam guard: windows t−60 … t+62 that touch a non-REAL row of the stitched-seam audit are dropped, plus Book21's own bad-print guard.

**Caveats.**
- K2 was found on the same history with a different outcome (the chance of a big move). The veto on Edge fires was never looked at.
- The chase veto is not tested; it is already live (gate_pullback_entry, law_extension_avoid).
- Promotion to the Brain only after a forward and the user's ✅.
