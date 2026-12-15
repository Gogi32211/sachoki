# RS_ATR_V1 — spec (human version of spec.json)

**Question.** The UNIVERSAL_BOOSTER_V1 post-hoc look on Edge fires showed the RS ≥ 21 gain living in high-ATR stocks. Is the same true on rows NOT seen in that look?

**Rows.** Liquid-500 non-fire rows with known RS (2.08 M). RS ≥ 21 (lake RS-age atoms) is compared with the rest: RS 1-20 days, or RS broken.

**Cell.** Day × ATR tercile × ret60 tercile × price band, with tercile cuts from MINE. x = M − the mean of the control rows in the cell; a cell needs ≥ 3 controls.

**Hypotheses (k = 2, α = 0.025).**
- H1: Δ in the high-ATR tercile − Δ in the low-ATR tercile.
- H2: Δ in the high-ATR tercile.

**First test.** MINE H1 < +0.25 → STOP.

**H1 SUPPORTED requires, on VERIFY 2013-21:**
- H1 ≥ +0.19
- block bound > 0 (mean block 60)
- ≥ 12/18 years positive
- above the p95 of 200 placebo draws

**H2 SUPPORTED requires:** VERIFY ≥ +0.19 and block bound > 0.

**Descriptive only.** HOLDOUT, plain % at 1/5/10/20 days, and the 10-bar ±1 ATR label.

**If SUPPORTED.** Only a forward seal follows. Nothing changes in the Brain without the user's ✅.

**Known limits.**
- Same years and market factor as the look that suggested it.
- The ≥ 3-controls rule thins the high-ATR RS rows.
