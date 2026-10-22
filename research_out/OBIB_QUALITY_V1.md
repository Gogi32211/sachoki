# OBIB_QUALITY_V1 — does the TC quality count on Outside / Inside Bars order outcomes?

Sealed 2026-10-23, seal `841a007510dd6b74`, k = 2. Code, spec and `out.txt` are in `research_out/obib_quality_v1/`.

**Events.** 804,903 OB/IB tokens with q, close ≥ $8.

| token | events |
|---|---:|
| OB↑ | 175k |
| OB↓ | 177k |
| IB↑ | 226k |
| IB↓ | 226k |

## Verdict ($21-89): 0 / 2

The q ladder is adjusted book-exit pp vs a matched control.

| | VERIFY q ladder | top − bottom (VERIFY) | ρ | MINE | verdict |
|---|---|---|---:|---:|---|
| OB↑ (q≥4 − q≤1) | q0 −0.53 · q1 +0.18 · q2 +0.10 · q3 +0.12 · q4 −0.76 · q5 −1.12 | −0.79 [−1.96, +0.34] | −0.60 | −0.49 | NULL |
| IB↑ (q≥3 − q≤1) | q0 −0.21 · q1 −0.18 · q2 −0.21 · q3 +0.13 · q4 −0.19 | +0.26 [−0.69, +1.16] | +0.50 | −0.00 | NULL |

## What it says

- **The quality count does not make OB↑ or IB↑ better.** For OB↑ the high-q end is, if anything, worse: all three VERIFY years are negative (−0.64 / −0.55 / −1.84), and MINE is −0.49. The CI includes 0.
  - A wide, high-volume, sharp-trend outside bar is energy, not direction. The quality criteria describe a dramatic bar, and dramatic bars do not pay on average.
- **IB↑ is flat** across q in both windows.
- **The other bands and the bearish tokens are noise:** $8-21, $89+, OB↓ and IB↓ are all ±1 pp with no consistent sign. The isolated cells are tiny and swing hard, e.g. OB↑ $89+ q5 +5.27 on n 151.

## Expectation check

- **Both NULL:** ✔
- **OB↑ high q slightly better:** ✘. It came out slightly worse, not significantly.

## Consequence

- **The q stays as a TC-faithful descriptor.** The 📶 tooltip says it does not order outcomes.
- **No change to V5 or anything else.** OB/IB join the rest of the TC layer: a description of the bar, not a signal.
