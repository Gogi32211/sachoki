# DUP_EXIT_V1 — a structural-failure exit (DUP / DUU) vs the book's trail, paired (2026-10-14)

**Question.** The one untested use of the P/D sequence codes: when a DUP (the first D-cross after a PU breaks down — "the reversal failed") or a DUU (close below the DU close) prints inside an open book trade, is exiting at the next open better than the book's trail? Spec sealed `7fe5c4c366cde897`, k = 3, α = 0.05/6, VERIFY read once.

**Design.** 442,429 edge-fire trades (opportunities table, one per ticker × signal date, $21+, 2021-10..2026-09-10), entry next open, 15 bps. Arm A = book exit (15 % hard stop, trail clip(12·ATR%, 15, 60) from the running high, 60-bar timer). Arm B = A plus exit at the next open after the code bar. Δ = B − A per trade; day-clustered bootstrap on the AFFECTED trades (where the structural exit actually fired).

## Result: 0 / 3 — the structural exit costs money in every year but 2022
| exit | affected (VERIFY) | Δ affected pp [CI] | years 22 / 23 / 24 / 25 / 26 | median A → B | PF A → B | bars to exit |
|---|---|---|---|---|---|---|
| **DUP** | 170,781 (69 %) | **−1.30 [−1.75, −0.81]** | +1.19 / −1.98 / −1.36 / −1.07 / −1.54 | +0.55 → −0.52 | 1.42 → 1.35 | 21 |
| **DUU** | 200,047 (81 %) | **−1.37 [−1.80, −0.93]** | +0.87 / −1.91 / −1.71 / −0.82 / −1.62 | −0.59 → −1.37 | 1.16 → 0.81 | 16 |
| either | 209,345 (84 %) | **−1.42 [−1.87, −0.95]** | +1.00 / −2.05 / −1.64 / −1.04 / −1.63 | −0.11 → −1.06 | 1.28 → 1.04 | 15 |

Cuts (VERIFY, affected): the loss is the same at every evidence count (ev 0–1 −1.2, 2–3 −1.3, 4+ −1.3 for DUP) and in both regimes (UP −1.33, DOWN −1.25). Book arm alone on VERIFY: mean +1.93 pp, median −0.46, win 48.9 %, n = 248k.

## Reading
- A DUP/DUU prints inside most trades (69–84 %) around bar 15–21, i.e. on the ordinary pullback of a trade that is still working; leaving there surrenders the right tail that the 12·ATR trail exists to hold. Same mechanism as TURN_USE_V1's 🔄+ exit (−2.2 pp) and the ATR×12 exit law: any signal-based early exit is a tail-cutter.
- 2022 is the only year it helps (+0.9…+1.2) — in a bear year early exits look smart; that is the regime, not the rule, and the 2023–26 cost (−1.1…−2.0 every year) is larger.
- No cut rescues it: not the evidence count, not the regime.

## Verdict
DUP / DUU are not exits either. The trail stays the only exit. This closes the P/D sequence family's last candidate use: display grammar only (U/DN row), small long-veto on the bear codes, nothing more. Nothing built.
