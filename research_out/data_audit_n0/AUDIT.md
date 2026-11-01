# N0 — new information sources: data audit (2026-11-01)

Probed live (SEC with the research User-Agent, Massive with the app key). No study, no outcome looked at.

| source | history available | known_from (no look-ahead) | join key | size / cost | verdict |
|---|---|---|---|---|---|
| 👔 Insider Form 3/4/5 — SEC "Insider Transactions Data Sets" (quarterly zips) | **2006 Q1 → 2026 Q1** (2003-05 not published; 2026 Q2-Q3 not yet) — gap after 2026-03 fillable from EDGAR submissions (ai_journal/edgar.py) | the filing date (FILING_DATE) | ISSUERTRADINGSYMBOL as filed + ISSUERCIK | ~8-17 MB per quarter, ~80 files, free | **GO** — N1 window MINE 2006-12 |
| 📊 Fundamentals XBRL — companyfacts (already on disk: source_data/sec/companyfacts.zip, 20,519 companies, 2026-10-29) | facts from FY2007, filed 2009 → 2026-07; all filers in XBRL from ~2011 | `filed` date of each fact | CIK → series via earn_stage0 earn_timing (7,542 CIKs ↔ 9,015 series) | 1.4 GB on disk, free | **GO** — N2 window ~2010-21 (MINE 2010-15 / VERIFY 2016-21) |
| 💠 Options — Massive | contract reference: back to 2015+; **daily option bars: rolling ~2-year window only (2024-11 OK, 2023-11 refused)**; no IV / OI in aggregates (IV would be computed); local GEX logs 2026-07 → | trade date | O:… contract tickers per underlying | full chains ≈ millions of calls; flat files would need S3 keys from the user's Massive dashboard | **20-year test impossible.** Before 12-29: optional 2-year download of a liquid-underlying slice (user decision); GEX forward read stays 2027-04-01 |
| 🩳 Short interest — Massive (FINRA) | 2017-12-29 → 2026-10-15 (on disk, A2) | settlement + 12 d | ticker | 51 MB, have it | **GO** — N4 window 2018-26 |
| 🏦 13F holdings — SEC data sets | 2014 Q1 + (zip 38 MB/quarter) | filing date (45-day lag) | CUSIP → ticker mapping needed | ~50 files, free | LATER (weak literature, heavy mapping) |
| 📰 News — Massive | from 2017-04 (AAPL earliest); no sentiment field in the response | published_utc | ticker | per-ticker paging | LATER (short history, no sentiment) |

## Decisions this needs from the user
1. **Options before 12-29** (the Massive Options subscription ends): (a) cancel as planned — nothing downloaded; (b) first download ~2 years of
   daily option bars for the ~500 most liquid underlyings (heavy; flat files would need S3 keys only the user can create); (c) keep it.
2. Order of the research: N1 insiders → N2 fundamentals (recommended), N4 short interest after.
