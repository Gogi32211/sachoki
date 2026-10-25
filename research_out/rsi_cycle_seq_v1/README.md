# RSI_CYCLE_SEQ_V1 (seal ebcece1c33b9d0a9) — sequences DO rank the RSI-cycle target out of sample, but mostly mechanically; 0 candidates (no money)

Points (definitions in spec): W1 oversold exit → target "RSI 50 before < 30"; W2 phase-1 reclaim → "close above H1";
W3 phase-2 hold → "close above prior high". Sequences on the point bar: TZ2, TZL2, C2.

| point | base y MINE / VERIFY | eligible keys | top-10 y lift MINE → VERIFY | placebo p95 | rank IC | deciding |
|---|---|---|---|---|---|---|
| W1 | 51.2 / 53.0 % | 162 | +15.2 → **+10.1 pp** | +5.5 | **0.70** | CONTINUE |
| W2 | 63.3 / 61.0 % | 24 | — | — | — | UNDERPOWERED |
| W3 | 38.7 / 43.9 % | 137 | +14.4 → **+6.1 pp** | +2.7 | **0.48** | CONTINUE |

Per key (m = 20): **0 CANDIDATE.** Several keys keep a large y lift with a positive corrected bound and all 3 years
(e.g. W1 Z2L46 … T1GL3 +17.9 [lb +5.7]; W3 Z2GL46 > T1GL3 +17.8 [+4.0], Z2GL46 > T1L3 +14.8 [+5.1]), but every one fails
the money rule: Book.adj of the top set is +0.32 (W1) / +0.22 (W3) pp — reaching the RSI target does not pay under the book exit.
The top keys are one theme: heavy bear bar (Z2/Z2G, often L46) followed by a T1/T1G reversal bar (often L3).

## Post-hoc diagnosis (diag_post_hoc.py — descriptive, does not change the verdict)
| | raw y lift (VERIFY) | within RSI-at-point quintiles | within distance-to-40-bar-high quintiles |
|---|---|---|---|
| W1 | +11.4 | **−0.5** | +10.7 |
| W3 | +6.9 | +3.0 | +4.0 |

W1's lift is MECHANICAL: the T1/T1G bar has already lifted RSI (median 35.8 vs 33.0), so "RSI reaches 50" is closer —
at equal RSI the sequence adds nothing. W3 keeps ~+3-4 pp of breakout odds after either control, still without Book money.

Conclusion: an RSI-path target rewards bars that move RSI/price toward the target, so ranking looks strong (IC 0.5-0.7)
but it is distance, not information. Targets defined in RSI space must be measured at EQUAL distance to the target.
