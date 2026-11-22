# ZONE_HEAVY_BREAKDOWN_V1 — H1 SUPPORTED, H2 dropped (seal deea518224982d4f)

First test (a): VERIFY liquid-500 heavy 1,187 / light 1,552 (≥ 300 ✓); hist Edge fire rows 0-5 bars after a heavy breakdown 1.6 % < 2 %
→ **H2 dropped** (a Brain veto on it would touch almost nothing). (b) VERIFY H1 −1.13 ≤ −0.19 → continue.

| H1 heavy − light DOWN exit (liquid-500) | diff | heavy x | light x | median diff | block bound | day bound | years neg | days / tickers |
|---|---|---|---|---|---|---|---|---|
| MINE (seen) | −1.17 | −0.84 | +0.33 | −0.53 | −0.20 | −0.16 | 7/9 | 1,202 / 868 |
| **VERIFY (decides)** | **−1.13** | −0.64 | +0.49 | **−0.28** | **−0.12** | −0.18 | **8/9** | 1,208 / 810 |
| HOLDOUT (descriptive) | **+0.49** | −0.09 | −0.58 | +1.19 | +2.03 | +2.39 | 2/5 | 704 / 649 |

**Verdict H1: SUPPORTED** (≤ −0.5, block bound < 0, median < 0, 8/9 years, ≥ 200 days, ≥ 100 tickers).
Caveats: VERIFY years 2013-19 −0.76 −0.64 −1.29 −1.09 −0.22 −0.04 +0.74, but 2020 −6.04 and 2021 −4.48 carry much of the mean (no
year-share gate in this bar); HOLDOUT 2022-26 reverses (+0.49 liquid, full universe −0.08) — era-dependent like the dip / momentum flip
(project_regime_timing). Full universe VERIFY −0.55 (bb −0.01, 8/9). Bands: 21-89 −1.17 (7/9), ≥ 89 +0.05 (nothing), < 21 −4.9 n 103.
VERIFY volume ladder (<1 / 1-1.5 / 1.5-2.5 / ≥ 2.5×): +0.49 / −0.15 / +0.19 / −0.64 — the contrast is light-is-good + heavy-is-bad,
not a smooth dose-response. Next per spec: candidate-audit; any veto / chip only with the user's ✅.

## Candidate audit (`audit.py` → audit.out / AUDIT.json, user ✅ 'g') — **KILL on 2 checks**
Survives (VERIFY): top-20 tickers removed −1.39 (bb −0.37), 1/99 trim −1.10, momentum + RS-relative cells −1.08, day-mean −1.32,
≤ 3 events/day −1.32, heavy ≥ 2× −0.78 (bb −0.01), heavy ≥ 3× −1.83 (9/9).
KILLED: **2020-21 removed −0.61, bound +0.37, median +0.03** (the significance lives in 2020-21); **light threshold not a plateau** —
light < 0.8× bound +0.56 (median +0.59), < 1.2× bound +0.10; heavy ≥ 4× bound +0.01. (The audit frame ends 2021-12-31 and builds the
box-width tercile inside liquid-500, so its 'as sealed' row is −1.31 / MINE −0.99 instead of −1.13 / −1.17.)
Lookahead review: vrel = volume[b] / avg_vol_20d[b−1] (known at b's close), zones_v2 causal from Z0, entry next open — clean.
→ Audit verdict KILL: not a standalone rule. Forward re-read sealed as HEAVY_BREAKDOWN_FWD (seal a78485c4b4de77d1, final 2029-11-19).
