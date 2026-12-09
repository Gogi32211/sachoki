# ORDERLY_RECOVERY_V1 — RESULT (seal 9de62c612e6ae5b2) — stage 1 (in-sample)

**0/2 — both NULL at the stage-1 gate; no forward seal.** The structural edge of BOTTOM_FINGERPRINT_V1 does not turn into reliable
money: an orderly recovery points the right way in every window but its bound is far from 0; the RSI veto flips between windows.
Buying the first HL1 after a deep low trails the market on average (median Book60 market excess −2.8 to −6.4 %), arm or not.

| | side | MINE Δ (u-matched) | VERIFY Δ | HOLDOUT Δ | block bound MINE / VERIFY | years | gate |
|---|---|---|---|---|---|---|---|
| H1 orderly recovery (PHYS K0 + M1 between the low and the HL1; 78 % of events) | + | +0.34 | +0.74 | +0.96 | −0.80 / −0.44 | 16/23 | NULL |
| H2 RSI lowest quintile on the HL1 bar (18 %) | − | −0.87 | **+0.80** | −0.31 | −0.09 / +1.67 | 11/23 | NULL |

| per window (H1) | arm n / days | arm M mean / median | contrast M mean / median | structural success arm / contrast |
|---|---|---|---|---|
| MINE | 18,297 / 1,666 | +0.02 / −2.75 | −0.53 / −3.09 | 33.4 / 20.0 % |
| VERIFY | 19,428 / 1,896 | −1.11 / −4.48 | −1.63 / −5.68 | 35.0 / 23.1 % |
| HOLDOUT | 13,703 / 1,038 | −0.50 / −4.75 | −1.60 / −6.41 | 35.5 / 27.8 % |

Notes:
- 65,928 events (all Book21-eligible deep-low → HL1 states), 100 % joined to the Analytics lake; u-terciles 0.378 / 0.686.
- H1 bands (MINE + VERIFY): < 21 +0.38 · 21-89 +1.16 · ≥ 89 −0.02; liquid-500 +1.57. H2 bands +0.58 / −0.20 / −1.19, liquid-500 −0.73.
- The structural success gap (H1 +7-13 pp inside u-terciles; H2 −10 to −14 pp) is large, but the trades it marks still lose to the
  market on average: holding to target-or-low is not the Book exit, and the bounces that "hold" are often slow.
- The features were picked on structural outcomes in all eras (bottom_fingerprint_v1), so this stage was in-sample by design; it
  failed anyway, so stage 2 is not sealed.

No live change.
