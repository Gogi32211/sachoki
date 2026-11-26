# SPLIT_SEAM_AUDIT_1D — app 1D store carries unadjusted split seams (audit 2026-11-26, no outcome)

**Cause.** `studio/incremental_delta.py` fetches each ticker's full adjusted history every night but stores only bars strictly
newer than the DB tail (daily append mode). After a split the stored rows stay on the old basis — the same frozen-basis design
as the intraday stores (memory: project_intraday_corpaction_basis). The 1D status there was UNRESOLVED; it is now **affected**.

**Detector** (`detect.py`, read-only on data/studio_analytics.duckdb): gap open_t / close_{t-1} within 7 % of 1/k or k
(k ∈ 2…100), confirmed when the research stitched frame (one download, one basis, ends 2026-10-28) shows NO jump that day.
2,251 integer-ratio gaps → **184 confirmed basis seams on 170 tickers** (174 reverse, 10 forward; 864 + 243 rejected as real gaps
because the stitched frame has the same jump) + **51 probable** after 2026-10-28 (err ≤ 3 %, no stitched cover). All confirmed
seams are 2026-05 or later (one 2025-05) → the store was last fully rebuilt around late May 2026.

**Liquid names (median $vol ≥ $3M, 22):** CRWD 4:1 07-02 · KLAC 10:1 06-12 · APH 2:1 09-03 · AZN 2:1 ADR 02-02 · EMBJ 4:1 11-16 ·
IESC 2:1 08-24 · MLI 2:1 07-01 · SFBS 2:1 08-20 · CDNL 2:1 11-12 · SENEA 5:1 11-17 · MQ · REAX · WLFC · BYND · MNTN · ABTC · ALIT ·
GPUS · GORO · CASK · MVST · SITC.

**What reads across a seam (wrong) vs what does not:**
| consumer | status |
|---|---|
| signals / V4 / EMA flags of NEW bars | ✅ computed on the fresh full fetch (one basis) |
| stored fwd_* / mae / mfe labels | ❌ 13,980 ticker-days within 60 bars before a seam (KLAC 06-10 fwd_5d −88 %, CRWD 07-01 −74.9 %) |
| edge_replay frame (prev close, gaps, rolling, path-sim) | ❌ 7 fake prod Edge fires ON seam days (KLAC G3 ⚡G3A ATM WSH 🎯3, APH G3 ⚡G3A ATM, SENEA, IESC, WLFC, MLI, SFBS); 166 fires in the 60 bars before a seam get path-sim through the jump |
| Brain new candidates | ✅ gate_split_seam (a62da6a3, 11-18) vetoes fires with a seam in the last 10 bars |
| paper / shadow OPEN positions held through a split | ❌ `_auto_close` walks stored bars since entry: forward split = fake hard stop, reverse = fake gain. None hit yet (all shadow trades in seam names opened after their seam) |
| analytics lake + Book21 research | ✅ up to 2026-10-28 (stitched); ❌ appended part: 49 integer gaps on 46 chains since 10-28 (ERJ/EMBJ, OMH, SENEA, CDNL, MNTN …) → forward reads would count them when they mature |

**Proposed fix (user decision):** (1) self-healing rebase in incremental_delta — compare the fresh fetch with the stored tail;
a consistent ratio ≠ 1 → rewrite that ticker's history from the fetch (refetch mode already exists); (2) auto_close / shadow:
scale entry / stop / peak by the factor or freeze the position on a seam; (3) one-time rebase of the 207 tickers (run_swap
only_tickers + refetch_from) after the nightly; (4) lake n06 contract: fail-soft flag on integer-ratio gaps inside the appended part.
