# OSC3_W_V1 — weekly oscillator families: 3/3 turn after an extreme vs 1/3

**Question.** On weekly bars, after an oscillator extreme, do all three oscillator families turning up within 3 weeks beat a single-family turn? H1 measures money (Book21 market excess). H2 measures the 130-session breakout rate.

**Oscillators.** The user's TradingView layout NOV 26, 1W:

| Oscillator | Settings |
|---|---|
| RSI | 14, with SMA55 |
| CCI | 20, hlc3, with SMA14 |
| Awesome Oscillator | 5 / 34 |
| Stoch RSI | 3, 3, 14, 14 |
| MACD | 12 / 26, SMA9 signal |
| WaveTrend | 10 / 21 |

**Families.** Grouped from a descriptive correlation run with no outcomes (600 liquid tickers, 2004-26). The figures are week-over-week change Spearman correlations.
- **A = RSI, CCI** (0.79)
- **B = AO, MACD, WaveTrend** (0.72–0.85)
- **C = Stoch RSI** (0.25–0.63 with the rest)

**Events (features.py).**
- **Weekly bars:** built per chain from the Book21 stitched frame, stamped on the week's last session; entry is the next open.
- **Turn-up:** one of the following crosses:
  - RSI over its SMA55;
  - CCI over its SMA14;
  - AO turns up;
  - Stoch RSI K over D;
  - MACD over its signal;
  - wt1 over wt2.
- **LOW:** in weeks j−6..j, any of RSI < 40, CCI < −100, K < 20, or wt1 < −53.
- **Family turn:** a member of the family turns up in weeks j−2..j. G = number of families that turned (0..3).
- **arm3 (arm):** LOW & G = 3 & G(j−1) < 3.
- **on2 (ladder):** LOW & G = 2 & G(j−1) < 2.
- **ctl1 (control):** LOW & G = 1 & a turn-up in week j.
- **Universe:** liquid-500 EVAL rows that fall on week ends. The first 90 weeks of each chain are warm-up and not used.

**Cell.**
- Day × ATR half × r60 tercile.
- r60 is ranked among the day's arm3 + on2 + ctl1 rows (same cutpoints for every arm).
- Each cell needs ≥ 2 control rows.
- x = outcome − the cell's control mean.

**Windows.** MINE 2004–12 (the data effectively start 2005-06), VERIFY 2013–21, HOLDOUT 2022 – 2026-10-02 (descriptive). Each window is purged to its horizon.

**First test (gates both hypotheses).** STOP if MINE x(arm3) < +0.25, or if 0 < x(on2) < x(arm3) does not hold in MINE (no 1→2→3 ladder).

**Hypotheses.** k = 2, α = 0.025, both claimed positive.

| | Outcome | SUPPORTED | WEAK |
|---|---|---|---|
| H1 | Book21 M | VERIFY ≥ +0.19, MINE > 0, block bound > 0, above the placebo p95 (200 within-day label shuffles) | ≥ +0.10 and day bound > 0 |
| H2 | Breakout130: max high of the next 130 sessions > max high of the prior 252 | VERIFY ≥ +3.0 pp, same conditions | ≥ +1.5 pp |

Otherwise NULL.

**Descriptive only.**
- HOLDOUT.
- The on2 ladder.
- Family pairs AB / AC / BC, and the control split by family.
- Year, price band, median.
- Plain % at 5 / 20 / 60 / 130 days, with MFE130.
- 10-bar ±1 ATR.

**Data contract.**
- 516,961 rows, 2,606 tickers, 2005-06-03 .. 2026-10-02.
- 0 duplicate rows. The contract check returned PASS with warnings.
- One warning: "rolling column filled on the first 5 bars". Warm-up is per chain, 90 weekly bars before any valid row, so the first liquid rows already carry full windows.

**Known weaknesses.**
- LOW is loose: 57 % of liquid weeks qualify. This is the pre-registered definition.
- H2 drops series that end within 130 sessions.
- ctl1 repeats within an episode.
- RSI and CCI were already NULL on 1D (RSI_CCI_DIV_V1, RSICCI_CROSS_V1).

**Review.** Independent review 2026-12-16. Two blockers were fixed: r60 rank pool, and the row-alignment assert. H2 is now masked by Book21 ok.
