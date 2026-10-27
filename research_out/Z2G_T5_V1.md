# Z2G_T5_V1 — Z2G/Z2 → T5/T3 doubles the LL hit rate and pays nothing: 0/3 (2026-10-27)

**Question.** A user-pasted external analysis of the TZ7 atlas proposed the code transition Z2G/Z2 (p-1) → T5/T3 (p), known at the close
of p, as the strongest causal LL candidate (P(LL) 18-21 % vs 4.7 % base). Seal `1db8d0d89623edb1`, k = 3, Protocol v2, Book2 A2.

| test | VERIFY | MINE | years + | verdict |
|---|---|---|---|---|
| A EV vs matched opportunity set (n V 138,725) | **+0.06** | +0.25 | 11/17 | FAIL |
| B EV − T5/T3 without the precursor | **−0.01** | +0.23 | 10/17 | FAIL |
| C EV − Z2G/Z2 without the transition | **+0.03** | +0.16 | 11/17 | FAIL |

**The decisive line (VERIFY):** EV marks an LL 19.8 % of the time vs 9.6 % (NO_PRE) and 9.4 % (NO_TRANS) — identification doubles —
while A2 is +0.06 vs +0.07 vs +0.04. Inside EV, the RSI split that raises the LL rate further (RSI<30: 37 % LL) pays worse (−0.28);
RSI ≥ 50 (6 % LL) pays best (+0.22). Pairs: Z2G→T5 −0.23, Z2→T5 −0.01, Z2G→T3 +0.20, Z2→T3 +0.21.

**Reading.** The cleanest demonstration so far that LL identification ≠ payoff: doubling P(LL) at the entry bar moves the excess return
by 0.0. Artifacts: `z2g_t5_v1/{spec.json, run.py, run.out, RESULT.json}`.
