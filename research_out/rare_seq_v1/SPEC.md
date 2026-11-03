# RARE_SEQ_V1 — sealed 2026-11-03 (Protocol v2.1)

**User:** find high win-rate sequences — rare is fine, collect them. Earlier mining used only frequent keys (n ≥ 300-700);
the rare regime is untested. A single rare cell can never be validated on its own, so the test is the BASKET.

**Tokens** (20-year DB, features.py, no outcomes): TZ (t_sig/z_sig, required on all 3 bars), L (l_sig), L5 (bar_line5),
RSI bin (rsi_14 // 10). Families: F1 = TZ+L ×3 bars · F2 = TZ+L+L5 ×3 · F3 = F2 + RSI bin of bar −2 and bar 0.

**Outcome:** Book21 trade (next open, 15 % stop, ATR×12 trail, 60 bars). Win = R2 > 0; A2 = vs date × band × ATR control.
Repeat of a key on the same ticker within 5 bars dropped.

**Selection (MINE 2004-12):** cells with 20-299 events and ≥ 15 days; basket = MINE win ≥ 70 %.

**First test (STOP):** basket's pooled VERIFY (2013-21) win > p95 of 2,000 n-stratified placebo baskets from the same rare
pool AND ≥ family VERIFY base + 3 pp. k = 3, α = 0.05/3.

**Verdict:** SUPPORTED = first test + VERIFY A2 ≥ +0.5, block bound > 0, ≥ 6/9 years, ≥ 100 days; WEAK = VERIFY A2 ≥ +0.3
and day bound > 0; else NULL. HOLDOUT 2022-26 descriptive. Contrast: frequent cells (n ≥ 300, win ≥ 60 %).
