# UNIVERSAL_BOOSTER_V1 — plan (approved by the user 2026-12-15, NOT sealed yet)

Question (side +): which context conditions improve MANY different Edge setups at once (like RS ≥ 21 and 1H 🕐DR do),
and does the gain depend on the stock's current "character" (the user's fractal "a" coefficient)?

## Part A — boosters (k = 8 + 1 interaction = 9, alpha = 0.05/9 ≈ 0.0056 one-sided)
Candidates, each a causal flag on bar t:
B1 two-level RS (sector ETF > SPY and stock > sector) · B2 close ≤ 15 % below the 52-week high · B3 EMA200 rising
(20-bar slope > 0) · B4 Coil-Floor held base as gate · B5 15m dual reclaim · B6 💥 intraday volume event ·
B7 close location in the bar's range > 0.67 · B8 SPY > EMA200 ∧ breadth > 50 %.
Positive controls (not counted in k): RS age ≥ 21, 1H 🕐DR — they must show up, or the harness is broken.
Per setup: Book21 market excess of fires with B vs without B, same day × ATR quintile × price band cell.
Read: share of setups improved + median Δ. MINE (2004-12): ≥ 60 % of setups and median Δ ≥ +0.25 → VERIFY (2013-21).
Placebo: 200 draws of B shuffled among the same setup's fires on the same day.

## Part B — the "a coefficient" (added 2026-12-15 at the user's request)
Character measured AT THE FIRE (not a fixed label per stock — STOCK_CHARACTER_OOS 0/4 showed labels do not persist):
- H  = Hurst, variance-ratio slope over lags 1,2,4,8 on a trailing 60-bar window (same formula as edge_replay / GATES_HIST_V1)
- ATR% (14)
- AC = lag-1 autocorrelation of daily returns, trailing 20 bars
- TAIL = largest |daily return| of the last 60 bars / ATR%
Step 0 (descriptive, no outcome): year-to-year persistence of each (per-ticker yearly median, Spearman y vs y+1).
H9 (the ONE pre-registered interaction, side +): pooled over B1-B8, Δ(booster) in the rough tercile (H low)
minus Δ in the smooth tercile (H high) > 0. Prior: 'rough path helped 9/10 setups' (edge_replay note, 2026-07-30).
Terciles cut on MINE only.
Descriptive map only (no verdict): every booster × H tercile × ATR quintile × AC tercile × TAIL tercile.

## Order
1. Wait for the nightly update (/tmp/sachoki_update.lock) — one heavy job at a time.
2. features.py (no outcome) → data contract → spec.json / SPEC.md → independent review → seal → commit.
3. Noise rehearsal → real run → RESULT.md → ledger → memory.
