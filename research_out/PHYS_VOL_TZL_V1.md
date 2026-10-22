# PHYS_VOL_TZL_V1 — physics + volume layers + T/Z/L

Sealed 2026-10-23, seal `2cce021682413a4e`, k = 2. It uses the same bars, label, windows and model settings as PHYS_VOL_V1. Code, spec and `out.txt` are in `research_out/phys_vol_tzl_v1/`.

**TZL features (16).** T/Z code, L line, the NE / wick / penetration / close / full suffixes, body-wick, gap-range, line5 and the vol bucket, plus the T/Z code and L line of the two previous bars.

## Verdict: 0 / 2 (by the registered +1 pp rule)

| test | spread +TZL | spread PHYS+VOL | Δ (CI) | years 24 / 25 / 26 | verdict |
|---|---:|---:|---|---|---|
| A all bars | +2.43 | +2.29 | +0.14 [+0.03, +0.26] | +0.08 / +0.14 / +0.24 | NULL |
| B 💪🏆 bottoms | +1.01 | +0.78 | +0.23 [−0.13, +0.58] | +0.25 / +0.01 / +0.48 | NULL |

## The whole ladder: VERIFY top-minus-bottom quintile spread (adj pp)

| features | all bars | 💪🏆 bottoms |
|---|---:|---:|
| ATR / price / RSI | +1.17 | −0.06 |
| + TZL only | +1.15 | +0.47 |
| + physics | +1.59 | +0.87 |
| + physics + volume | +2.29 | +0.78 |
| + physics + volume + TZL | **+2.43** | **+1.01** |

## What it says

- **On all bars, T/Z/L adds almost nothing.** Alone it adds 0.00 over price/ATR/RSI. On top of physics and volume it adds +0.14: tiny, but positive in all three years. Its gain share is about 5 %, led by bar_line5 and the previous bars' T/Z code.
- **On 💪🏆 bottoms, T/Z/L matters more, as expected.** Alone it lifts the spread from −0.06 to +0.47; on top of everything it adds +0.23, positive every year but not significant. Here the gain share is about 10 %: the previous bars' T/Z code (tz_1 / tz_2), line5, the full suffix and body-wick. The book's bottom edges are written in this language (T1 capit, Z-absorption, L34 continuity), and the model picks up the same thing.
- **All four layers together rank bars about +1.3 pp better than price / ATR / RSI on all bars, and about +1.1 pp on 💪🏆 bottoms.** No layer passes the +1 pp increment on its own. The information is spread thin across many features, which is the whole-picture finding again: real, but modest.

## Expectation check

- **A +0.2..+0.5:** ✔ (+0.14, a little below the band).
- **B larger:** ✔ (+0.23).
- **Both < +1 pp:** ✔.

## Consequence

No build.

**Contribution by layer (all bars):** physics +0.4 · volume +0.7 · T/Z/L +0.1.

If a combined score is ever wanted, the honest version is one model over all layers, sealed for forward data, with a realistic expectation of about +1 pp. It is not a single rule. That is a decision for the user.
