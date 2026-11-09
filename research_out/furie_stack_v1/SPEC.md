# FURIE_STACK_V1 — sealed 2026-11-09

**Question.** FURIE curve ORDER (user's two arrangements), first bar, side + (buy), Book60 market-excess M:
- **H1 A — dip inside rise:** price < F128 and price < F192 and F128 > F192 (A false on t−1).
- **H2 B — big falls, small turns:** F128 < F192 and s192 ≤ −0.05 and the 12 slope flips ↑ on t.

F_N = causal fit end on closes t−N+1..t (no repaint). k = 2, α = 0.025.

**Outcome-free pre-check (done).** Jaccard vs EMA26/34 analogs 0.12 (A) / 0.11 (B) → not an EMA-stack copy. A vs F12 version 0.81.

**First test.** MINE 2004-12 M < +0.10 → STOP.

**Control.** Same day × band × ATR quintile × 20-day-return quintile, bars not in the state (B: none on t-10..t).

**Bar.** SUPPORTED = verdict_v3 SUPPORTED on 2004-21 + MINE and VERIFY > 0 + control Δ ≥ +0.10 in MINE and VERIFY;
without the control condition → CONTEXT_NOT_ORDER; else WEAK / NULL. 2022-26 descriptive.

Prior: A may sit in the pullback family (a good one); B looks like falling-knife catching (usually bad). Nothing live changes.
