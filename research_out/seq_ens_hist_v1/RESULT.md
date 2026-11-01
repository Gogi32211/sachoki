# SEQ_ENS_HIST_V1 — result (seal c23c655a053fe2d9, Protocol v2.1, k = 2)

**0/2 — both NULL, and the first test STOPs both.** The SEQ ⤴/⤵ and ENS chips from the frozen buyseq_context.json carry no out-of-sample information.

## Setup

- Parity vs the live `lookup` / `lookup_ensemble`: 5,000 / 5,000.
- Coverage on 2004-21: SEQ ⤴ on 19 % of liquid bars, ⤵ on 16 %; ENS up on 5 %, down on 2.4 %.

## Results

| | MINE 04-12 | VERIFY 13-21 | pooled Δ | block bound | years + | HOLDOUT 22-26 (table's own era) |
|---|---|---|---|---|---|---|
| H1 SEQ ⤴ − ⤵ | +0.04 | −0.05 | **−0.01** | −0.10 | 7/18 | +1.14 |
| H2 ENS up − down | +0.06 | +0.06 | **+0.06** | −0.09 | 7/18 | +1.42 |

- **The chip's own metric (fwd-20 up %) also collapses out of sample.**
  - SEQ ⤴ vs ⤵: 53.3 vs 52.5 (MINE) and 54.2 vs 53.4 (VERIFY), a gap of +0.8 pp. In 2022-26 the gap is 54.5 vs 45.9 (+8.6 pp).
  - ENS unanimous up vs all bars: +0.25 (MINE) and −0.07 (VERIFY), but +1.39 in 2022-26.
  - ENS unanimous down vs all bars: −0.40 / +0.23 (sign flips), but −1.34 in 2022-26.
- **No price band and no winner layer separates the arms.** Every band and layer sits within ±0.21 pp; body/wick is −0.14.

## Reading

The effect lives only in the era the cells were selected on, so it is a selection artefact (same as CONF_HIST_V1).

**Limitation:** only the `anyb` and `lh` signal keys were rebuilt.
