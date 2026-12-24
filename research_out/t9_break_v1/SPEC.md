# T9_BREAK_V1 — spec (sealed 2026-12-24; plan approved by the user "ki, daluqe da gaushvi")

**Question.** T9 bought at the next open is ≈ 0 over 20 years. Is T9 useful as a *waiting* bar — buy only the upward break of the
two-bar pattern within 3 bars — and does T9 itself add anything to the same break after an ordinary green bar?

## Data contract
- Book21 stitched frame 2004-01-02 … 2026-10-28; universe = ok rows with ≥ $10M average daily dollar volume, 10,025,349 rows; lake match 100.0 %.
- `check_frame.py --features` on data/flags.parquet: result in `contract.out`. `features.py` reads no return.
- Knowability: pattern, levels, FLOOR (on p) and RS (on t) are known at the close of t; entry is the next open.
- 24,445 bars satisfy the candle rule but carry a higher-priority code in the app; they count as ordinary green bars (the app's T9 decides).

## Rules, tests, bar
See spec.json (binding). Outcome-free counts: T9 up-breaks 181,865 (6,411 tickers, 5,551 days); ordinary up-breaks 955,687;
with RS + FLOOR 16,982 vs 63,856. Control-cell coverage 95.7 % (H2, ≥ 3 rows) and 79.0 % (H3, ≥ 1 row).
H3 uses ≥ 1 control row because ≥ 3 would keep only 51.7 % of the arm; fixed before any outcome was read.

Prior expectation: H1 probably fails (tight-base breakouts −0.22 in ACCUM_HJW_V1; CLUSTER_TRIGGER_V1 0/2).
