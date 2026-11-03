# SEQ_V4U_V2 — the sealed bar was met again (157 UP / 984 DN), but the audit shows STATE + COMPOSITION, not order: no new usable sequence (seal 382b5123a7d2a72a, k = 2)

**Universe.** ATR ≤ 10 % and no ended series.
- This removed 40 k / 49 k bars for ATR and 1.1 k / 3.3 k for ended series (MINE / VERIFY).
- A2 was clipped to [−25, +51] in MINE and [−31, +68] in VERIFY.
- The control is the last key in the same ATR decile.
- 91 k S2 and 5.40 M S3 sequences were eligible.
- **The rank IC between MINE delta and VERIFY delta is S2 −0.014 and S3 −0.017.** Across all sequences, the MINE order does not
  predict the VERIFY order.

**First test** (top / bottom 1 % against 2,000 random selections). It passed on every side, by tiny margins:

| | MINE | VERIFY | placebo p5 / p95 |
|---|---|---|---|
| S2 UP | +1.87 | +0.31 | −0.01 / +0.07 |
| S2 DN | −1.58 | −0.25 | |
| S3 UP | +2.11 | +0.10 | +0.05 / +0.06 |
| S3 DN | −1.83 | −0.09 | |
| pooled UP | | +0.10 | 0.045 / 0.055 |
| pooled DN | | −0.09 | |

**Per-sequence bar** (all five conditions): **157 UP and 984 DN passed**, which is a FORWARD_CANDIDATE label by the sealed rule.

**Magnitude audit** (AUDIT.json; post-hoc, descriptive):
1. **DN = the x_mtf_conf_0 state** ('mtf_conf 0/3 HARD SKIP', already −5 in V4).
   - It appears in 952 of the 984 DN passers.
   - On its own on t: −0.94 / −2.10 (median −3.5 / −5.0).
   - Persistent over 3 bars: −2.35 / −3.43.
   - The top DN sequences are illiquid: dollar volume **0.1-0.3× the universe**, only 34-103 tickers in VERIFY, and 5 tickers carry
     40-60 % of the sum.
   - What passes is "conf 0, persistent, on thin names", which is a state and a composition. The order adds nothing.
2. **UP = Edge keys in sample.** The passers are uf_edge_h1dr / conf4 / g3g3 / x_edges_any chains.
   - The Edge setups were designed on 2022-26, which is these very windows.
   - The top sequences have 67-184 VERIFY days and a 10-day share up to > 1.
   - The union of the top-100 passers has a mean of +2.8 but a **median of +0.46**, so it is tail-driven.
   - The 20-year retest already put the Edge book at about +0.5.
3. **V1's passers under V2:** 1,872 of 2,001 UP are still eligible (V2 Δ +1.41), and 3,694 of 6,107 DN (−2.43). The same keys.

**Verdict.** Under the corrected measurement, the 2- and 3-bar ORDER of the V4-U signals carries no information beyond what V4
already scores (the conf_0 state, the Edge keys). No sequence is added to V4 or the Brain.
- Post-hoc and only for a possible new sealed test: x_mtf_conf_0 PERSISTENCE (3 bars) −2.4 / −3.4 against a single bar
  −0.9 / −2.1. The thin-name confound (dollar volume ≈ 0.3×) must be controlled first.
