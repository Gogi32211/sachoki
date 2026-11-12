# SPY15_FWD_V1 — sealed forward read (2026-11-12)

**Question.** Edge account with slots of booked × 0.85 / 10 and all idle cash in SPY (≈ 15 % SPY) vs today's 10-slot book with cash at 0 —
better Sharpe without a deeper drawdown, on production fires after the seal?

**Window** 2026-11-12 → 2028-11-10 (halves at 2027-11-10). Interim (numbers only) on or after 2027-11-15; the single read on or after 2028-11-17.

**Bar.** CONFIRMED = better in ≥ 40/50 paired runs, median ΔSharpe ≥ +0.05, maxDD not worse, both halves > 0. WEAK = ≥ 35/50 and both
halves > 0. First test: median ΔSharpe ≤ 0 → NULL.

**Origin & honesty.** RESERVE_MASS_V1 descriptive BLEND (46/50, 50/50, 33/50). Pre-seal dry runs on past prod fires: 2-year windows
+0.151 (41/50) and 0.000 (25/50) — the effect is market beta: it pays when SPY beats the book. Drawdown was shallower in every window.
A CONFIRMED read says nothing about the signals.
