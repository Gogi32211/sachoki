# FWD power audit — 2026-11-07 (no forward data read)

**Method.**
- **Curve (`curve.py`).** For every 20-year EDGE setup (2004-21, lake A_book60), windows of 60, 110, 250 and 500 trading days were slid across the history. The spread of each window's mean around the setup's own 2004-21 mean was then binned by n.
  - Fit: **SE ≈ c · n^−0.25**. Fires cluster in time, so SE shrinks with n^0.25, not n^0.5.
  - The spread includes each setup's own regime drift, which is real forward uncertainty.
  - Example: 300 fires in a 5-month window give SE ≈ 1.5 pp.
- **Audit (`audit.py`).** Design sizes come from each spec (minimum N, or an assumption written in the row). The output is the MDE at 80 % power and P(bar met) if the true effect equals the bar or twice the bar.
- Daily-contrast designs use their own variance: RS_AGE from stats2, MOM60 and TUG from their dry runs.

| study | window | events | bar | MDE | P(meet ∣ true = bar) | P(∣ 2×bar) | |
|---|---|---|---|---|---|---|---|
| ACCTR | 5 m | 150 | −1.0 | 4.5 | 0.14 | 0.29 | underpowered |
| BASECOMP | 5 m | 300 | +0.5 | 3.7 | 0.09 | 0.16 | underpowered |
| BL_U4 | 21 m | ~300 | +0.5 | 2.0 | 0.23 | 0.41 | underpowered |
| CONF20 | 5 m | ~20k | −0.5 | 1.2 | 0.26 | 0.65 | underpowered |
| CYCLE_Z2T1 | 5 m | 100 | +1.0 | 5.0 | 0.13 | 0.26 | underpowered |
| EXPLOSION | 5 m | ~300 | <0 | 3.7 | — | — | underpowered |
| GEX | 5 m | 300 | +1.0 (α/4) | 4.6 | 0.06 | 0.18 | underpowered |
| LAYER_SCORE v1/v2 + LSG | 5 m | every bar | ≠0 | 0.8 | — | — | weak |
| LL_RS | 5 m | 1000 | >0 | 3.1 | — | — | underpowered |
| MOM60 | 24 m | daily | +0.5 | 1.5 | 0.21 | 0.51 | underpowered |
| NORSS_TURN_TRAP | 11 m | 1500 | <0 | 1.9 | — | — | underpowered |
| PBRC | 5 m | 300 | +0.3 | 3.7 | 0.07 | 0.11 | underpowered |
| PINNED | 5 m | 150 | −1.0 | 4.5 | 0.14 | 0.29 | underpowered |
| RECENT_CTX | 12 m | ~500 / ctx | 0.5 | 2.6 | 0.12 | 0.25 | underpowered (BH makes it worse) |
| RS_AGE | 12 m | daily | +0.3 | 1.4 | 0.14 | 0.29 | underpowered |
| RS_DR_DEFAULT | 6 m | ~5000 | +0.5 | 1.8 | 0.17 | 0.40 | underpowered |
| RTB_EXT | 12 m | ~3000 | −1.0 | 1.6 | 0.46 | 0.92 | weak |
| S2D_RALLY | 6 m | ~500 | −0.5 | 3.3 | 0.10 | 0.19 | underpowered |
| SHAKEOUT_IGNITION | 12 m | 300 | >0 | 3.0 | — | — | underpowered |
| TUG | 24 m | daily | −0.25 (α .10) | 0.5 | 0.41 | 0.79 | weak |

VOLTGT is an account simulation and is not covered here.

**Verdict.** 17 of 20 forward reads cannot detect the effect sizes they test; the MDE is 1.2-5 pp against bars of 0.3-1.0 pp. Only TUG, RTB_EXT and the every-bar layer scores have a fair chance.

**What it means.**
- A NULL from these reads is **not** evidence against the edge.
- A CONFIRMED from a 5-month window would require a 3-5× in-sample effect. That is itself suspicious, because of the winner's curse.
- The sealed 20-year tests, with Fama-MacBeth beside them, are the primary evidence.
- Forward reads should be treated as **sign checks**. When a decision depends on them, their windows should be lengthened, to roughly 3-5 years for 0.5 pp effects.
- No spec was changed. Every amendment is the user's decision.
