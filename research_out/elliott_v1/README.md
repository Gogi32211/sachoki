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

## 1W + Ultra (2026-12-11, user "gaakete orive")
- **1W.** The same engine on the Studio 1W bars, which are dated by their week start (Sunday).
  - Superchart 1W 〽️ EW row; chart button on 1W (`/api/elliott/{t}?tf=1w`, with Massive's forming week when the basis agrees).
  - 1W table on lake weeks (Mon-Sun; close ≥ 3, weekly $vol ≥ 5 M; 1.59 M undecided weekly bars, 2004-21). It reads like 1D:

| 1W | expects | P 2004-21 | 2022-26 |
|---|---|---|---|
| ↑2 | HL | 72.0 % | 71.1 |
| ↑3 (not yet above 1) | HH | 47.1 % | 44.7 |
| ↑4 | HL | 91.5 % | 92.3 |
| ↑5 (not yet above 3) | HH | 48.0 % | 48.0 |
| ↑B | LH | 60.1 % | 63.9 |
| ↑C (not yet below A) | LL | 37.9 % | 43.4 |
| ↓2 | LH | 68.7 % | 73.0 |
| ↓3 | LL | 36.5 % | 39.2 |
| ↓4 | LH | 90.6 % | 93.2 |
| ↓B | HL | 73.9 % | 66.4 |

- **Ultra.**
  - Nightly store: `data/elliott_state.parquet` (`python elliott.py store`, 8 s; update_all.sh step after 🛤 PATH). One row per tf + ticker: bar, d, w, nx, ok, p, guess, inv, since, age.
  - `attach_latest`: r["ew"]["1d"] only when the row's scan date is the store bar; r["ew"]["1w"] when the weekly bar is 0-14 days before the scan date.
  - Column 〽️ (1D on top, W below) with the tooltip; sorted ↑ first.
  - 22 filters: 1D phase groups, next swing HH / HL / LH / LL, decided ✓, ≥ 70 %, fresh ≤ 3 bars; 1W phase groups; 1D and 1W both ↑.
  - CSV column `ew`.

## Does the phase add anything? check_distance.py (2026-12-11, descriptive, 2004-21, 8.0 M undecided bars)
- Compared each phase's P(HH/HL) with the P of ALL legs at the same distance to the reference.
  - Distance = ATRs between the running extreme and the previous same-kind pivot.
  - Buckets: 0-0.5 / 0.5-1 / 1-2 / 2-3 / 3-5 / 5+.
- **Δ (phase − distance-matched) is within ±1.3 pp for all 14 phases.**
  - ↑4 HL 92.1 % vs 91.4 %; ↑3 HH 43.8 vs 43.3; ↑C HL 61.4 vs 62.0; ↓4 HH 9.2 vs 10.2.
  - The % on the chip is "how far price is from the previous swing", not Elliott information.
  - Falling legs: P(HL) 43 → 58 → 71 → 83 → 92 → 98 % with distance. Rising legs: P(HH) 59 → 47 → 34 → 20 → 11 → 3 %.
- **Reading.** EW stays a map: structure, invalidation level, Fibonacci zones. Its probabilities add nothing over the plain zigzag
  distance. Trading value is untested; the priors are NULL (FIB_SR_V1, HARMONIC_LIMIT_V1, PB_ENTRY 0/10).

## Pivot labels + ↺ABC (2026-12-11, user "da ABC?")
- **Pivot labels.** A chart pivot now carries the wave its own leg was counted as while it was running, on the last bar before
  its confirmation. The label is known then and never changed.
  - The previous labelling used the count on the confirmation bar. There the C pivot never appeared: the count already ran past
    8 legs and re-anchored.
  - 7 tickers 2021-26: C 0 → 38, A 63, B 42.
- **↺ABC.** On the bar where a wave 4 enters wave 1's zone (rule 3), the "1-2-3" was not an impulse; Elliott reads it as an A-B-C.
  - This resolves the "3 or C?" dilemma towards C. Known on that bar.
  - Shown as: Superchart chip ↺↑ABC / ↺↓ABC, CSV EW_ABC, and a yellow chart marker "↺ 1-2-3 = ABC". NVDA 2021-26: 8 events.
- A/B/C as wave labels still appear only after a counted 5-wave impulse. A stand-alone 3-wave counter-trend move shows as 1-2-3
  until the ↺ABC bar.

## 2×ATR vs 3×ATR (k_compare.py, 2026-12-11, user "3 atr gaakete da Seadare tu jobia"; lake 2004-21, 15.1 M bars)

| | 2×ATR | 3×ATR |
|---|---|---|
| bars per leg | 8.7 | 18.1 |
| pivot labels 1 / 2 / 3 / 4 / 5 (%) | 13.9 / 22.1 / 39.2 / 5.5 / 5.9 | 14.0 / 22.1 / 38.8 / 5.6 / 5.9 |
| A / B / C (%) | 5.6 / 4.1 / 3.8 | 5.7 / 4.1 / 3.8 |
| completed impulses per 1000 legs | 58.6 | 59.2 |
| ↺ABC per 100 legs | 3.1 | 3.4 |
| re-anchors per 100 bars | 5.35 | 2.52 |
| phase changes per 100 bars | 12.3 | 5.8 |
| max \|Δ\| vs distance-matched base | 1.1 pp | 2.4 pp |

- **Per leg the counts are identical.** The share of legs reaching wave 5 or C does not change with the swing size; the structure
  is scale-free, a fractal. 3×ATR does NOT give "more complete" counts; my earlier expectation was wrong.
- **Per bar 3×ATR is half as noisy:** half the re-anchors and phase changes, and half the labels on the chart.
- **Information stays ≈ 0 over distance.**
- **Choice = degree, not quality.**

## Step 1 — SUB35: does the 1H 3-vs-5 subdivision of a 1D leg carry information? (sub35_test.py; STOP)
- Method: for every 1D zigzag leg (2× and 3×ATR, daily bars built from the same 1H bars), count the waves inside the leg on 1H
  (zigzag at θ = 0.15 or 0.236 × the leg).
- Outcomes: full = the next leg goes beyond the leg's start; cont = the following leg goes beyond its end.
- Contrast: n3 − n5, matched in cells of size (ATR) × duration × direction × with-trend; month-cluster bootstrap.
- Pre-stated STOP: |Δ| < 3 pp on both outcomes.

| data | legs | Δ full (n3 − n5), 4 variants | Δ cont | verdict |
|---|---|---|---|---|
| 1H 2022-26 (bars_from_1m) | 365 k | −1.1 … −2.4 pp | −0.3 … −0.6 | STOP |
| 1H 2004-21 (hist_1h) | 1.15 M | −1.2 … −2.7 pp (17/18 years negative) | −0.4 … +0.5 | STOP |

- 3-wave legs are fully retraced slightly LESS often than 5-wave legs, the opposite of Elliott. Continuation ≈ equal.
- Full retracement rises with the number of sub-waves: choppier and longer legs get retraced more.
- Conclusion: the subdivision is not used for counting. It is at most a label.

## Steps 2-5 — EW v2 counting (backend/elliott_v2.py, in the app since 2026-12-12)
Ideas taken from the TradingView review (TV_REVIEW.md). The swing source is the same causal ATR zigzag; only the count choice changes:
- **#2 protected swing (MQLSoftware).** In an up-trend, the low before each new HH is protected. The trend flips only on a close beyond it.
  A count against that trend, while it has ≤ 3 legs, is read as an A-B-C correction instead of 1-2-3 (m = corr).
- **#3 count lock.** The previous bar's anchor is kept while it still gives a valid reading.
- **#4 contracting diagonal.** Wave 4 may enter wave 1's zone if wave 4 stays beyond wave 2, L4 ≤ L2, L3 ≤ 1.15·L1 and L5 ≤ 1.15·L3 (dg = 1, ◇).
  W-X-Y and triangles are not added: they need ≥ 5 more legs and were rare in all the scripts reviewed.
- **#5 auto degree (FEELS).** Among 2 / 3 / 5×ATR, the largest whose count is past wave 2 (field ewa, k).
- **#1 (1H 3-vs-5) STOPPED**, see above, so it is not used.

### v1 vs v2 (v2_compare.py: 4,000 random lake series, 2004-21)
| | v1 2× | v2 2× | v1 3× | v2 3× | auto |
|---|---|---|---|---|---|
| share of pivots labelled A/B/C | 13.5 % | 28.0 % | 13.6 % | 27.1 % | 33.5 % |
| read as a correction (protected swing) | 0 | 9.3 % | 0 | 8.4 % | 9.6 % |
| phase changes per 100 bars | 12.2 | 13.1 | 5.8 | 6.2 | 4.8 |
| pivot fails Elliott's expectation | 22.4 % | 23.0 % | 22.4 % | 23.0 % | (other scale) |
| wave 4 / 5 labels (thousands) | 27 / 29 | 42 / 40 | 13 / 13 | 20 / 18 | — |

- A-B-C is twice as frequent, which is what the user asked for. Diagonals keep waves 4-5 alive instead of restarting.
- Rule consistency is unchanged (77 %). Auto is the calmest variant.

### v2 tables (elliott_table_v2_k{2,3,5}.json, build_v2.out): distance check
- Per (mode × direction × leg), P(the leg ends beyond its reference) vs the distance-matched base of all legs.
- |Δ| ≤ 3.3 pp at 2× (≤ 6.1 at 3×, ≤ 8.7 at 5×).
- The sign follows direction: ↑ counts +2 … +6, ↓ counts −2 … −9. That is the market's upward drift, not wave information.
- The phase still adds ≈ nothing beyond distance + direction. The % in the app are descriptive frequencies.

## ⌛ + auto change (2026-12-12, user "daamate ⌛ da autoc shecvale")
- **Trigger case:** AAPL 2026-03-12. Auto (5×) still said ↑3 HH 43 % while the reversal from 280.9 was 98 % of 5×ATR; 2× and 3× had already turned down. It flipped to ↓C one day later.
- **⌛ (elliott_resume.json, `python elliott_v2.py resume`, 20 s):**
  - Per 10 % bin of the running leg's reversal (share of K×ATR, causal), we measure P(the leg still makes a new extreme) over 2004-21.
  - ⌛ = P < 50 %. That starts at 80 % of K for 2×, 70 % for 3×, 60 % for 5× (1D; 1W the same).
  - At 90-100 %, P = 40 / 24 / 13 %.
- **Auto now** = the largest K with a count past wave 2 whose running leg is NOT ⌛ (else the largest; else 2×).
- **LAG (lag_check.py, 4,000 series):** at the zigzag confirmation, the next leg (the correction) is already 74 / 70 / 67 % done (median, 2× / 3× / 5×).

| | 2× | 3× | 5× |
|---|---|---|---|
| next leg done at confirmation | 73.7 % | 70.1 % | 67.2 % |
| legs where ⌛ was right before confirmation | 62 % | 85 % | 96 % |
| next leg done at the first right ⌛ | 54.7 % | 49.1 % | 42.2 % |
| bars earlier (median) | 1 | 3 | 9 |
| legs with a FALSE ⌛ first | 34 % | 36 % | 41 % |

- A zigzag count is always about two thirds of a leg late. ⌛ moves the warning to about the middle of the leg, at the price of a false alarm in a third of legs.
- Wave numbers stay a map (structure, invalidation, Fib), not timing. The phase adds ≈ 0 over distance (EW_DISTANCE).

### ⌛ made sticky (same day) — the first version flickered
- First ⌛ (current reversal) made auto noisy: 12.4 phase changes / 100 bars (old auto 4.8).
- ⌛ now uses the DEEPEST reversal since the running extreme (`_rv_max`). It stays until a new extreme or the confirmation.
- The table was rebuilt on that definition. ⌛ thresholds: 2× 80 %, 3× 80 %, 5× 70 % (P(resume) < 50 %).
- Auto: 10.5 changes / 100 bars. That is still about 2× the old auto: the price of switching degree when the big leg is stale. For a calm view, use 3× (6.2).
- Lag (sticky):

| | 2× | 3× | 5× |
|---|---|---|---|
| next leg done at confirmation | 73.7 % | 70.1 % | 67.2 % |
| ⌛ right before confirmation | 62 % | 72 % | 94 % |
| next leg done at the first right ⌛ | 54.7 % | 53.8 % | 47.8 % |
| bars earlier (median) | 1 | 2 | 7 |
| legs with a false ⌛ first | 34 % | 25 % | 31 % |
