# ZONE_PCROSS_STORE — persistent daily P34 / P89 / TZL / zone feature store

Built by `build.py` (≈ 2 min, no outcomes) into `/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/`:
- `daily.parquet` — 32.4 M rows (every Analytics-lake daily bar 2004-01-02 → newest). Causal columns: ema34 ema89, p34 p89
  (open < EMA < close = app `_cross34` / `_cross89`), tz lsig tz_prev gap has_tzl (studio DBs), p34_age p89_age, zone z0_d zlo zhi
  zpos zage k34 k89 ztype zdvs (zones_v2, from Z0 on).
- `zones.parquet` — 679 k zones_v2 with ztype / ctx / zdvs and the LABELS zb_d zl (future — never use as a feature).
- `CONTRACT.json` — 0 duplicate (tk, d) / (sym, d); P34 5.0 % of bars, P89 2.9 %, P34∧P89 = 38 % of P89; TZL coverage 59-87 % of all
  lake bars by year (95 % of in-zone eligible bars 2004-12); AMD 2026 spot check.
**Nightly** since 2026-11-22: update_all.sh runs build.py right after the Analytics lake (~70 s, peak RSS ~7-8 GB, light arrow
loader + DuckDB join, verified identical to the first Book21-based build except 6 / 21.6 M TZL rows where the studio DB has duplicate
(ticker, date) rows — tie-break now deterministic: ORDER BY universe, t_sig, z_sig, l_sig).
Join to Book21: `bk = Book21(..., hist=analytics_lake/bars_1d.parquet)`; `bk.rows_of("sym", S.sym, S.d)`. Rebuild after the lake updates.
