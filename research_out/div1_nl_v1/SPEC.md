# DIV1_NL_V1 — the user's CRM arrow 1 (first weekly Stoch RSI up-cross with price divergence) on the RESERVED non-liquid universe

Approved 2026-12-16 ("ki, daluqe da gaushvi"). Protocol v3, k = 1, α = 0.05, seed 20261124. Origin: post-hoc cell of STOCH2_W_V1 (liquid-500, seen): div1 H2 +5.1 / +3.4 / +3.8 pp.

## Data contract
- rows.parquet: 755,987 weekly up-crosses (all chains) · 0 duplicate (tk, d) · PASS with warnings. Liquid counts reproduce STOCH2 exactly (div1 7,685 / 67,037 crosses).
- Decision universe: Book21-ok, NOT liquid-500 EVAL row, NOT point-in-time top-500 → div1 ≈ 31.9 k, ctl ≈ 158.6 k, ~9 k tickers.
- WARN right-censoring: H2 path must end inside the window and the chain. Bad prints: rows with a bad print on r..r+131 dropped (both arms).

## Arms
- div1 = plow6[j] < plow6[p] & kmin6[j] > kmin6[p] (p = previous up-cross in the chain).
- ctl = every other up-cross that is neither div1 nor STOCH2 arm2 (the post-hoc control).

## Test
- Cell: day × ATR half × r60 tercile (ok non-liquid pool), ≥ 2 controls.
- H2: hit10 = +10 % above entry open before the 6-week-low stop, within 130 sessions (a session touching both = stop); x in pp.
- First test: MINE < +2.5 pp → STOP.
- SUPPORTED: VERIFY ≥ +3.0 pp & MINE > 0 & block bound > 0 & beyond placebo p95. WEAK: VERIFY ≥ +1.5 pp & day bound > 0.
- H1 money (Book21 M), HOLDOUT 2022-26, liquid SEEN numbers, chain ever/never liquid split: descriptive.

## Known weakness
Post-hoc origin; H2 depends on stop distance (div1's stop is tighter); +10 % easier for volatile names (cell holds ATR half; median ATR % reported); money ≈ 0 in liquid VERIFY. Priors: OSC3_W 0/2, HIDDEN_DIV 0/4, RSI_CCI_DIV 0/6, STOCH2_W 0/2.

## Review
Independent review 2026-12-16: no blocker; 5 should-fix applied before sealing (130-session bad-print guard, ok-only tercile pool and descriptives, ok log counts, ever-liquid split).
