# LL_DEPTH_V1 — the fall from the previous HH does not make a good LL; deeper is worse (2026-10-27)

**Question (user).** How deep must the fall from the previous HH be for a 3-3 LL to be a good reversal? Seal `5edd2706628a8ffb`, k = 2,
Protocol v2; event = LL confirmed (a + 3), Book2 A2 (excess vs matched opportunity set). 462k LL events (MINE 229k, VERIFY 233k).

| test | result | verdict |
|---|---|---|
| T1 deepest − shallowest dd_atr quintile | VERIFY **−0.94** (MINE +0.21), quintiles V +0.17 / +0.08 / +0.13 / −0.26 / **−0.77**, Spearman **−0.90** | FAIL (monotone the wrong way) |
| T2 minimum drop | MINE means for drop ≥ 10/15/20/25/30 %: +0.16 / +0.15 / +0.06 / +0.06 / −0.08 — none reaches +0.5 | NULL |

**By drop % (A2, MINE → VERIFY):** 0-10 % −0.02 → +0.09 · 10-20 % +0.23 → −0.07 · 20-30 % +0.16 → −0.29 · 30-50 % −0.09 → −0.79 · 50 %+ −0.02 → −1.63.
Same shape in every price band in VERIFY. Slow declines (> 23 bars HH→LL) are worse in VERIFY (−0.46). All LLs: +0.10 / −0.13.

**Reading.** There is no depth at which an LL becomes a good buy. 2004-12 shows a faint hump at 10-30 % (≤ +0.23); 2013-20 is
monotone downward — big falls keep falling (the 20-year "deep oversold is negative" law). Artifacts: `ll_depth_v1/{spec.json, run.py, run.out, RESULT.json}`.
