# FURIE 32×128 on AMD — descriptive case (single ticker, not sealed)
AMD 2003-09..2026-10, 5,694 bars with both fits. Entry next open; raw forward 20-bar return; episodes = 20-bar cooldown.
| group | episodes | f20 (ep) | up20 % | all-bar f20 | f5 |
|---|---|---|---|---|---|
| all bars | 285 | +2.54 | 52.1 | +2.52 | +0.47 |
| ⇊ | 36 | +2.44 | 51.4 | +1.78 | −1.98 |
| ↓↑ | 183 | +3.73 | 55.7 | +3.15 | +0.53 |
| ↓↑⇊ | 19 | +3.77 | 47.4 | +3.41 | −0.39 |
| ↑↑ (control) | 186 | +4.15 | 49.7 | +4.60 | +1.15 |
| 128 up, any 32 | 206 | +3.57 | 51.7 | +4.02 | +0.90 |
| ↑↓ | 158 | +0.07 | 44.3 | +0.95 | −0.23 |
| 128 down, any 32 | 186 | +1.90 | 53.0 | +0.59 | −0.06 |
- ⇊ ≈ base (CI90 of ep − base −4.5..+4.5); keeps falling 5 bars (−2.0).
- ↓↑ = the 128-bar trend being up; the 32-bar pullback adds nothing (↓↑ ≤ ↑↑ / 128-up).
- ↑↓ the only CI excluding 0 (−4.6..−0.3), below base in all 3 eras — but that is "128 trend down", same story mirrored.
- A2 on AMD is +6 for all bars (AMD itself = winner) → raw f20 used for the comparison.
