# RS_TURN_ADJ_V1 — 🔻💪 then 🔺 on the next bar

Sealed 2026-10-22, seal `4d1afa89c1aaabb8`, k = 2. Code, spec, `out.txt` and the post-hoc `descr_b.*` are in `research_out/rs_turn_adj_v1/`.

**Census.** Eligible liquid bars give 10,424 ADJ_RS events, 26,873 ADJ events with any 🔻, and 242,774 NO_BOTTOM 🔺 bars.

## Test A — is 🔻💪→🔺 better than a 🔺 with no bottom? NULL

| $21-89 | N | Δ pp | CI | placebo p |
|---|---:|---:|---|---:|
| MINE | 2,384 | −0.08 | [−1.03, +0.94] | 0.83 |
| VERIFY | 2,659 | −0.17 | [−1.17, +0.85] | 0.75 |

The VERIFY years are 2024 −0.18, 2025 −0.62 and 2026 +0.58. Adding RS does not rescue ADJACENT_TURN_V1: the turn bar is no better than any other markup bar.

**Descriptive, no verdict: without RS the turn is worse.** ADJ_noRS, meaning 🔻 without RS followed by 🔺, has these results:

- **$21-89.** MINE −0.47 (p 0.10). VERIFY −1.16 [−2.02, −0.28] (placebo p 0.002).
- **$89+.** VERIFY −0.99 (p 0.008).

This is a veto hypothesis, "a bottom without RS that turns up is a trap". It was not registered and would need its own sealed family.

## Test B — wait for 🔺, or enter at 🔻💪? PASS as registered, but the magnitude is mostly mechanical

The registered paired comparison is the same episode, entered after the 🔺 bar minus entered after the 🔻💪 bar.

| $21-89 | Δ pp | CI |
|---|---:|---|
| MINE | −2.00 | [−2.40, −1.59] |
| VERIFY | −2.36 | [−2.76, −1.99] |

The VERIFY years are 2024 −2.35, 2025 −2.03 and 2026 −2.74, so the result is **PASS: entering at 🔻💪 is better**.

⚠️ **The flaw.** The episodes are selected because the next bar became 🔺: an up day that closes in its upper half. For the 🔻💪 entry, that is future information. The ~2 pp is mostly that up day's own move.

**The point-in-time version** below is post-hoc and descriptive. It uses ALL 🔻💪 bars entered at their next open, whatever happens next, against waiting for 🔺.

| adj pp | all 🔻💪 | 🔻💪→🔺 entered at 🔺 | difference |
|---|---:|---:|---:|
| $21-89 MINE | +0.49 | +0.04 | −0.45 |
| $21-89 VERIFY | +0.86 | +0.49 | −0.37 |
| $8-21 VERIFY | +1.82 | +0.62 | −1.20 |
| $89+ VERIFY | +0.94 | +0.32 | −0.62 |

The direction holds in every band and window: waiting for 🔺 costs money. The honest size is about 0.4-1.2 pp, not 2.4. Only 4-7 % of 🔻💪 bars are followed by 🔺 at all, so waiting also means missing most of them. This agrees with the confirmation-costs law.

## Expectation check

- **A NULL:** ✔
- **B ≤ 0:** ✔. The registered magnitude is inflated by next-bar selection; the PIT read is −0.4 pp in $21-89.

## Consequence

- **Builds.** Nothing is built.
- **Practical reading.** The 🔺 after 🔻💪 is not a buy signal. If a 🔻💪 bar interests you, its own next open is the better entry.
- **Open hypothesis.** "🔻 without RS → 🔺 = trap" is open for a sealed test.
