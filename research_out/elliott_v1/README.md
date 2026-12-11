# 〽️ EW — automatic Elliott phase + likely next swing (2026-12-11, display only)

User: "modi exla chvens apps vaswavlot fibonachi … calke xazi … romel fazaSi imyofeba … HH, LL, LH, HL … tableshic … calke grafikzec".
Choices (asked): ATR zigzag · Elliott rule + 20-year % · chart = wave numbers + HH/HL + Fibonacci zones + invalidation line.

## What it is
- `backend/elliott.py`. Swings come from a causal 2×ATR14 zigzag. A pivot is known only on the reversal bar.
- At each bar the count uses only bars up to that bar. Anchor = the earliest of the last 9 pivots that:
  - is the extreme of everything after it, and
  - gives a count within 8 legs that passes the rules.
- Legs: 1-5 impulse, 6-8 A-B-C. Rules:
  - wave 2 stays above the start;
  - wave 3 ends beyond wave 1;
  - no wave 4 / wave 1 overlap;
  - wave 3 is not the shortest;
  - B ≤ 138.2 % of A.
- Next swing = the pivot that will end the current leg, against the previous same-kind pivot.
  - Rule: 2→HL, 3→HH, 4→HL, 5→HH, B→LH, C→LL (mirrored in a ↓ count). 1 and A have no rule (majority shown with "?").
  - "✓" = already decided: the running extreme is past the reference.
- Fibonacci zones of the current leg and the invalidation price ride along: 2: 50/61.8/78.6 % · 3: 1/1.618/2.618×1 · 4: 23.6/38.2/50 % ·
  5: =1, 0.618×(0→3), 1.618×1 (+ max by rule 2) · A: 38.2/50/61.8 % of the impulse + wave-4 low · B: 50–100 % of A · C: 0.618/1/1.618×A.
- Superchart row 〽️ EW: chip 1 = phase (▸ on its first bar), chip 2 = next swing.
  - CSV columns: EW, EW_NEXT, EW_P, EW_INV.
- Chart button 〽️ EW (1D) shows today's count: blue zigzag, HH/HL/LH/LL marks, Fibonacci lines, red invalidation line and the
  next-swing arrow. It includes today's live bar.
- Causality: `backend/tests/test_elliott_no_lookahead.py` (3/3). Records never change when later bars arrive.

## 20-year table (table.json; python backend/elliott.py build, 34 s)
- Lake bars 2004-01-02..2021-12-31, close ≥ 3, $vol ≥ 1M, 8.0 M undecided bars.
- P(the leg ends beyond its reference), in the count's own frame. 2022-26 is shown for stability only; it was not used in the fit.

| count · leg | Elliott expects | P(that) 2004-21 | 2004-12 | 2013-21 | 2022-26 | n |
|---|---|---|---|---|---|---|
| ↑2 | HL | 72.9 % | 72.2 | 73.4 | 69.5 | 1.73 M |
| ↑3 (not yet above 1) | HH | 43.8 % | 44.1 | 43.5 | 41.6 | 1.16 M |
| ↑4 | HL | 92.1 % | 92.4 | 91.9 | 90.2 | 450 k |
| ↑5 (not yet above 3) | HH | 44.7 % | 45.8 | 43.8 | 39.8 | 181 k |
| ↑A | (none) → HL | 70.4 % | 70.5 | 70.2 | 65.9 | 255 k |
| ↑B | LH | 62.5 % | 63.1 | 62.0 | 67.2 | 271 k |
| ↑C (not yet below A) | LL | 38.6 % | 39.4 | 37.9 | 41.1 | 137 k |
| ↓2 | LH | 68.8 % | 69.1 | 68.5 | 71.8 | 1.76 M |
| ↓3 (not yet below 1) | LL | 38.3 % | 38.2 | 38.3 | 41.0 | 1.04 M |
| ↓4 | LH | 90.7 % | 91.3 | 90.1 | 91.1 | 381 k |
| ↓5 (not yet below 3) | LL | 36.8 % | 37.0 | 36.6 | 42.1 | 144 k |
| ↓A | (none) → LH | 66.8 % | 67.5 | 66.3 | 67.3 | 193 k |
| ↓B | HL | 69.5 % | 67.9 | 71.0 | 68.6 | 196 k |
| ↓C (not yet above A) | HH | 42.1 % | 40.6 | 43.4 | 39.8 | 112 k |

## Reading
- The counter-trend legs (2, 4, B) end where Elliott says 69–92 % of the time. That is mostly the anchor construction: a deeper move
  re-anchors the count.
- The trend legs that have NOT yet passed their reference (3, 5, C) reach it only 37–45 % of the time. The automatic count
  expects more than happens, so read their % rather than the rule.
- Description only, not a signal. No edge is claimed or tested. Fibonacci levels ≈ any swing level in our data (FIB_SR_V1 0/2).
