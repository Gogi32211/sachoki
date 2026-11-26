# HOLD_SEQ_V1 — RESULT: 0/2 (both first-test STOP)   seal a4503cd862b9ad47

Δ = arm minus control in the same cell; M = Book60 minus same-day market (pp). One Δ per ticker-day.

| test | MINE 2004-12 | VERIFY 2013-21 | 2004-21 pooled | block / day bound | years | verdict |
|---|---|---|---|---|---|---|
| H1 🔵HOLD (same base, 1-20 bars) → Edge, vs the same Edge in a base without HOLD | **+0.09** → STOP | −0.21 | −0.08 (median −1.18) | −0.32 / −0.17 | 8/18 | NULL (STOP) |
| H2 Edge (1-20 bars) → 🔵HOLD, vs HOLD without Edge | **+0.20** → STOP (< +0.25) | +0.07 | +0.13 (median −1.40) | −0.24 / −0.10 | 8/18 | NULL (STOP) |

- HOLDOUT empty: the 20-y Edge fires (edge_hist v1/v2) end in 2021. H1: 4,383 days / 5,728 tickers; H2: 4,107 days / 5,723 tickers.
- **H1:** a prior HOLD adds nothing to an Edge. Largest setups Δ −0.13..+0.28 (Zone-Retest −0.07, RTB-Base −0.13/−0.09, Zone-Retest-E
  +0.11, Confluence≥3 +0.06, QZ-Capit +0.02); lag 1-5 −0.13; all price bands slightly negative.
- **H2:** a HOLD after an Edge is a little better than a plain HOLD (+0.13, right sign in both windows) but under the first-test bar and
  the bound; the whole thing stays below market (arm M MINE −0.26, VERIFY −0.76). Only 62.7k of 243k HOLD bars are in the Book21
  universe (illiquid names drop). POST-HOC: Edge 1-5 bars before +0.28, 11-20 −0.42; ≥ 2 setups +0.24 vs 1 setup −0.92; ≥ $89 −0.84.
- First run crashed in the cell-id code before printing any number (fixed, commit "test.py crash fix"); spec unchanged.
