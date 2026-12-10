# FAKE_BREAK_LTF_V2 — box-exit anatomy on 15m: fake vs real (sealed, Protocol v3)

## Data contract
- **Events:** app ▭ box exits (FAKE_BREAK_V1, liquid-500 days), 2004-01 … 2026-09.
  - fake = close back inside the box within 5 sessions.
- **Features** (features.py, no outcomes), 52,736 exits:
  - 2004-21 from hist_15m.duckdb, 41,154;
  - 2022-26 from bars_from_1m, 11,582; 451 exits have no 15m.
  - The daily-basis ratio |log f|: p99 0.005 (hist) / 0.002 (massive). Rows with > 0.02 are excluded.
- **Knowability:**
  - H1 uses exit-day bins only (known at the close of t). Entry is the next open.
  - H2 uses the next session's first hour (known at 10:30 ET of t+1). Entry is the 10:15-10:30 close of t+1.
  - That price is put on the daily basis with the t+1 Book21 close — an outcome-side input, read only in test.py.
- **Seen:** MINE 2004-12 was screened in FAKE_BREAK_LTF_V1 (45 comparisons). The H1 score and the H2 rule were chosen there.
  - VERIFY 2013-21 has never been looked at.
  - PROD 2022-26 is descriptive.
- **Guards:** Book21.ok on the exit row; no one-day |log close step| > 0.35 on t−20 … t+21.

## Hypotheses (k = 2, α = 0.025 each)
- **H1:** late-push score quintile within cell (Q1 early decisive … Q5 late push). The score is the sum of the signed z-scores of
  vol_last_hour, −vol_first_hour, last_hour, −first_hour, t_extreme, −max_beyond.
  - First test: VERIFY fake Q5 − Q1 < +3 pp → STOP.
  - Money: Δ1 = cell-demeaned SM(Q1) − SM(Q5). SM = the exit-direction market-excess h20 (next open → close t+20).
- **H2:** next-session first-hour follow-through, tercile within cell.
  - First test: VERIFY fake top − bottom > −5 pp → STOP.
  - Money: Δ2 = the mean of the cell-demeaned S1030 over the CONFIRMED (top tercile) exits. S1030 enters at 10:30 of t+1.
- **SUPPORTED:** Δ ≥ +0.19, block bound > 0, ≥ 6/9 years, ≥ 200 days.
- **WEAK:** Δ ≥ +0.095 and day bound > 0.

## Cells
Direction × dist quintile × hpct tercile. Cuts are frozen from MINE: dist [0.7259, 0.9323, 1.1744, 1.5537], hpct [11.8102, 19.4324].
