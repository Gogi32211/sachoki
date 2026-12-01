# TZ_ARROWS_V2_Z2G_FWD — sealed 2026-12-02

**Question.** On a Z2G bar, does the ↑ arrow (score ≥ +2 of 52 frozen families) beat the same-day Z2G bars without an arrow over the next 20 sessions, on data after the seal?

- **Rule frozen:** `rules_frozen.json` (Z2G only) + `arrows_frozen.py` (= backend/tz_arrows.py at seal).
- **H1 (k = 1, α 0.05 one-sided):** mean of [EX − same-day mean EX of no-arrow Z2G bars] over ↑ bars > 0. EX = r20 (open t+1 → close t+20) − same-day mean of all eligible bars.
- **Window:** Z2G bars ≥ 2026-12-02 with a matured outcome. **Verdict read 2029-12-31, ONCE**; interim 2027-12-31 descriptive only (`--interim`). The script refuses earlier.
- **First test:** ≥ 300 days and ≥ 100 tickers, else UNDERPOWERED.
- **Bar:** CONFIRMED = Δ ≥ +0.19 and block bound > 0 · WEAK = Δ ≥ +0.095 and day-cluster bound > 0 · else NULL.
- **Descriptive:** liquid-500 Δ, ATR × band matched Δ, score dose-response, monthly Δ, raw win %.
- **Seen before the seal (not evidence):** 2013-21 +0.41 / +0.35 med (liquid +0.37), 2022-26 +0.83 / +0.59 (liquid +0.45), 12/14 years; adds beyond RS / Edge (post-hoc CHECK_RS).
