# DYNAMIC_PROFILE_V2 — dynamic profile of 44 edge-book setups (descriptive, post-hoc, 2026-11-04)

Same read as DYNAMIC_PROFILE_V1 on every setup with ≥ 15,000 fires 2004-21 (🧱OB excluded): monthly day-mean A2 → Kalman local level
(drift q by MLE, 200-shuffle noise check), changepoints vs 60 shuffles, SPY trend × vol regimes, persistence. RESULT.json, run.out,
dynamic_heatmap.png (rows sorted by the 20-year mean, colour = Kalman edge).

- 12 STATIC (drift not beyond shuffled months), 32 VARIABLE. Kalman curves of different setups barely co-move (median pairwise r
  0.13): each setup has its own weather, not one market factor.
- Static AND positive — the most trustworthy: 🎯T3-RS-Dip +0.67 (17/18 years, eras +0.76 / +0.61 / +0.68), 🎬StopVol-Confirm +0.64
  (13/18), QZ-Capit🏆RS +0.54 (13/18), Zone-Retest🕐DR +0.38, QZ-Capit🕐DR +0.34. Static and negative: G3+RL −0.83, D+L1 −0.22, Atomic −0.16.
- Variable and positive: 🧊Coil-Floor +0.70, RTB-Base🕐DR +0.58, RTB-Base🏆RS +0.49, Atomic🏆RS💎 +0.40 — good on average with
  long bad stretches (2008-14 era −0.36 / −0.60 / −0.29 for the RTB / Atomic RS variants).
- Two kinds of variation: fast swings (Confluence, G3→G3, Zone-Retest-DiT, RTB 🧊CONSO: changepoints ≈ shuffle noise, lag-2/3
  monthly autocorr ≈ 0 → not forecastable) and SLOW DRIFT: the ZRT🟢 family decays smoothly (ZRT🟢L46 +0.59 → +0.19 → −0.19;
  ZRT🟢🔎iv +0.66 → +0.30 → −0.20; L46🔵dw +0.72 → +0.12 → −0.14), ⚡G3-Abs +0.69 → −0.46 → −0.16, Atomic🏆RS💎 rises
  −0.29 → +1.05. zrt_l46 and g3abs are live Brain setups.
- Regimes split by setup type (post-hoc): mean-reversion setups do best in quiet declines (SPY↓ vol low: ZRT🟢 +1.7..+2.0, QZ-Capit
  +0.7..+1.2, RTB watch +1.0), momentum / base setups worst there (HighBase −1.34, Parabola −0.99, Coil-Floor −1.12) — why one
  book-wide regime veto failed (REGIME_VETO_V1).
