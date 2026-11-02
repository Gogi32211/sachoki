# SEQ_V4U_V1 — the sealed bar was met on both sides, but the magnitude audit shows ARTEFACTS: not usable (seal 7ee0621dfdddbb18, k = 2)

**Scope.** 445 event keys (twins folded, ≤ 20 % of bars).
- 92.7 k eligible 2-bar sequences and 5.53 M eligible 3-bar sequences (n ≥ 300 in MINE, ≥ 100 in VERIFY).
- Rank IC between MINE delta and VERIFY delta: S2 0.050, S3 0.012.

**First test** (top / bottom 1 % vs 2,000 random selections). It passed on every side:

| family | side | MINE | VERIFY | placebo p5 / p95 |
|---|---|---|---|---|
| S2 | UP | +2.11 | +0.58 | −0.02 / +0.09 |
| S2 | DN | −2.04 | −2.07 | |
| S3 | UP | +2.38 | +0.34 | +0.11 / +0.12 |
| S3 | DN | −2.06 | −0.63 | |

**Per-sequence bar.** 2,001 UP and 6,107 DN sequences passed, which is a FORWARD_CANDIDATE label by the sealed rule. The best of
them reach VERIFY +8.9 pp and −15.6 pp, larger than MINE.

**Magnitude audit** (AUDIT_SEQ.json, AUDIT_DIST.json — post-hoc, descriptive). The size of the effect comes from
**composition, not order**.
1. **DN top** (x_mtf_conf_0 → ⚛K2 → _gr_c, and the related sequences):
   - The median ATR of the events is **17 % per day (2021-23) and 70 % (2024-26)**. These are ultra-volatile names.
   - A2's top ATR quintile is too coarse at the tail. These names under-perform even their own quintile, by −15 pp.
   - The sequence only selects them; the order adds nothing.
2. **UP top** (ovdmap_cd30 → vol7_mr_plus …): the medians are negative (−2.4 / −2.8). The "delta" comes from the CONTROL. The last key
   alone falls from −0.7 (2021-23) to −6.9 (2024-26), which is contamination of the control, not lift from the sequence.
3. **⚛ DIST-TR → Edge fire** (−5.6 / −7.1 pp vs an Edge fire without it):
   - **16-33 % of these events are ended series**, against 0.1-0.2 % of all Edge fires.
   - The likely cause: DIST-TR (EMA50 > EMA200 + compressed ATR) marks pinned acquisition targets and delisting names.
   - The medians are only −2.3 / −2.9.

**Verdict.** No usable sequence. Every effect large enough to matter is an extreme-ATR or ended-series artefact.
- A clean answer needs a NEW sealed test, SEQ_V4U_V2. It would cap ATR% (e.g. ≤ 10 % per day), exclude series that end within the
  horizon, use a median-robust statistic, and match the control on the same ATR decile.
- Post-hoc, worth a sealed test of its own: an Edge fire on a DIST-TR name. The ended-series share there is real information for the
  Brain (a pinned target has capped upside).
