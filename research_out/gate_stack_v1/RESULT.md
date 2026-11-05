# GATE_STACK_V1 — the stack pays (both eras), 3 KEEP (in-sample), 0 HARMFUL, 7 REDUNDANT (seal 1c362f5d73d6fa8c, 2026-11-05)

**Headline.** The 10 acting gates together lift the day's mean A:
- **Part A** (Brain candidates 2021-11 → 2026-10, 600,625 fires, 1,232 days): **+0.132 pp** [+0.007, +0.265] at α 0.005, every year positive
  (2021 +0.01 … 2025 +0.23). Equal mean A +0.44, gate-weighted +0.57, 5.2 % vetoed, mean weight 0.90.
- **Part B** (historical Edge fires 2004-21, 2.17 M fires, 4,386 days, the 5 bar-computable gates only): **+0.063 pp**
  [+0.003, +0.115], 16/18 years positive (2009 −0.37).

| gate | mode | touches | A touched / untouched | Δ part A [99.5 % CI] | part B Δ | verdict |
|---|---|---|---|---|---|---|
| vol-adjacency | veto | 0.29 % | −2.11 / +0.45 | **+0.0075** [+0.002, +0.012] | n/a | **KEEP** (in-sample) |
| sector-lag 🥇 | ×1.15 | 14.7 % | +1.23 / +0.30 | **+0.0080** [+0.001, +0.016] | n/a | **KEEP** (in-sample) |
| weekly repeat | ×0.8 | 2.6 % | −0.19 / +0.46 | **+0.0034** [+0.001, +0.006] | n/a | **KEEP** (in-sample) |
| RS/DR default | ×0.5 | 22.2 % | +0.13 / +0.53 | +0.057 [−0.012, +0.121] | +0.027 [−0.008, +0.061] | REDUNDANT (largest point estimate) |
| sub-200 rally | veto | 3.4 % | −0.18 / +0.46 | +0.028 [−0.021, +0.087] | +0.014 | REDUNDANT |
| pinned | veto | 0.5 % | −2.27 / +0.45 | +0.011 [−0.018, +0.034] | **+0.022** [+0.005, +0.043] | REDUNDANT (KEEP on 2004-21) |
| Hurst > 0.65 | veto | 1.1 % | −0.79 / +0.45 | +0.010 [−0.004, +0.024] | −0.001 | REDUNDANT |
| 1H-DR | ×1.1 | 11.1 % | +1.14 / +0.35 | +0.003 [−0.002, +0.007] | n/a | REDUNDANT |
| weekly ⚖️W ≥ 5 | ×1.1 | 49.2 % | +0.65 / +0.24 | +0.002 [−0.006, +0.010] | n/a | REDUNDANT |
| S2D rally (new) | ×0.5 | 0.7 % | **+0.58 / +0.44** | −0.003 [−0.016, +0.005] | +0.004 (touched −1.24 / +0.09) | REDUNDANT |

## Reading
- **No gate is harmful.** Every point estimate except S2D is on the right side. The stack is worth about +0.13 pp per day
  on 2021-26 and +0.06 on 2004-21.
- **Most gates touch too few fires to be measured one by one.** "REDUNDANT" here means "no measurable individual contribution
  at α 0.005". It does not mean wrong. Each gate's own touched / untouched contrast points the right way, except S2D on part A.
- **The three KEEPs are all designed on 2021-26** (in-sample here), and their data (1H, weekly, sector) do not exist for 2004-21.
  Their keep is therefore not replicated.
- **S2D on the Brain's own candidates.** In 2021-26 the S2D-touched candidates did better (+0.58 vs +0.44). On 2004-21 they did
  worse (−1.24 vs +0.09). The lake-wide HOLDOUT effect (−1.83) is on all rows. The Brain's candidates are mostly reversal setups,
  and there the haircut does nothing measurable. The forward read (2027-08-02) decides.
- **The weekly ⚖️W booster touches half the fires (49 %)** and adds ≈ 0. It is a candidate for report-only, as a simplification.
  Removing it would also change nothing measurable.
- The 1H-DR and sector-lag boosters overlap (Jaccard 0.26).

## Proposal (user decision; nothing changed)
Keep the stack. Optionally simplify the weekly ⚖️W ×1.1 to report-only, because it touches 49 % of fires for ≈ 0. Keep the
S2D ×0.5 until its forward read, but note that on Brain candidates 2021-26 it reads the wrong way.
