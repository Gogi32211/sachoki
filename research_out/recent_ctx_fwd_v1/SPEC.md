# RECENT_CTX_FWD_V1 — sealed 2026-11-05 (forward, k = 95)

**Question.** The 🔍 why engine's recent layer (2017-26, in-sample) lists contexts that help or hurt a setup in the recent
regime: for example Coil-Floor in a strong stock's dip, Zone-Retest when it is over-extended. Do they keep their direction
on fires after today?

**Hypotheses.** 95 (signal, context, direction) triples, frozen in spec.json. Origin and filters:
- the census keeps contexts with ≥ 40 paired days in the last 12 months;
- twins are dropped;
- RTB-Base EMA50 contexts are excluded: they are sealed separately as RTB_EXT_FWD_V1.

**Statistic.** Same-day difference: A(signal ∧ context) − A(signal ∧ ¬context). Signals are the Brain prod codes (EDGEP); S2D
uses the lake marks.

**Forward.** Fires 2026-11-06 → 2027-11-05. Read on or after **2028-02-07**, once.

**Bar.** CONFIRMED: right sign, BH-FDR q < 0.10, |difference| ≥ 0.5 pp, ≥ 40 days. WEAK: right sign, p < 0.05 uncorrected.
Else NULL. A confirmed context becomes a proposal for the user's ✅.
