# SEC_EVENTS store + SEC_GAINERS_DESC_V1 (2026-12-11)

User 2026-12-11: "rogor gavaketot es?" → "ki, daiwye orive" (step 1 = store, step 2 = descriptive look).
GAINERS_PRE_V1 showed that volume energy predicts how big the next move is, not which way. Direction needs catalysts and
supply. Massive news covered 2 of the 28 gainers of 12-10, so the source is SEC EDGAR instead.

## Store — `research_features/sec_events/` (builder `backend/sec_events.py`)

| file | what |
|---|---|
| evidence.parquet | (sym, cik) pairs seen together: Form 3/4/5 issuer symbol 2006+ (SEC bulk), Massive 8-K 2020+, Massive Form 4 2025-10+, current maps |
| segments.parquet | per symbol, non-overlapping day ranges → cik (evidence span; ±400 d pads split at gap midpoints) |
| filings.parquet | 3.69 M filings of 20,980 CIKs, 2001+: 8-K (items as bits) / 6-K / S-1 F-1 S-3 F-3 (+ASR, MEF, /A) / EFFECT / RW / 424B1-3-4-5-7 / NT / 25 / 15 / periodic / proxy; `acc_et` = EDGAR acceptance in ET |
| shares.parquet | 356 k share counts of 13,315 CIKs (XBRL dei:EntityCommonStockSharesOutstanding 97.8 %, else us-gaap) |
| cik_meta.parquet | name, current tickers, SIC, first filing, filer category |
| daily.parquet | one row per lake row (ticker, d): cik, mapq, raw_close, rs_age, shelf_age, s1_age, b424_age, b5_age, pipe_age, defic_age, nt_age, news_age, news_t, news_pre_t, items_t, news_30, pend_n, shares, sh_lag, mcap, rot |
| CONTRACT.json | build facts, mapping share by year / raw price band |

`update` (nightly): EDGAR daily form index since the last stored day → per-CIK submissions JSON → new filings; XBRL frames
for the latest share counts; then `daily` rebuild (~1 min, peak RSS 4.5 GB).

## Data contract

- **Rows / keys:** 32,846,265 rows = lake rows, 0 duplicate (ticker, d), 21,468 chains, 2003-09-10 .. 2026-12-10.
  check_frame: PASS with warnings.
  - WARN thin 2003: the lake starts 2003-09. Analyses start 2004-01-02.
  - WARN raw_close steps > 35 % (0.16 %): raw_close is meant to step at splits / spin-offs. Returns always come from the
    adjusted lake close; raw only sets price bands.
- **Knowability:** acceptanceDateTime is UTC. MSFT 2.02 8-Ks are accepted 20:0xZ in summer and 21:0xZ in winter = 16:0x ET.
  - A filing belongs to session t if accepted in (16:00 ET of t−1, 16:00 ET of t]; after 16:00 it moves to the next session.
  - `news_pre_t` = accepted before 09:30 ET of t, or after the previous close.
  - Shares are known at their filing's acceptance (accn join), else at filed + 1 day.
  - Split factors use executed splits only. 23 future-dated records in splits_all are ignored.
- **Join / mapping:** 89.8 % of lake rows get a CIK; CS rows 82-84 % in 2003-04 and 90-96 % from 2006.
  - By raw band: <$1 91 %, $1-5 91 %, $5-20 93 %, ≥$20 92 %.
  - mapq 1 = point-in-time evidence; 2 = current-ticker mapping limited to the symbol's latest lake run and the CIK's filing life.
  - All 28 gainers of 2026-12-10 mapped.
- **Price basis:** lake prices are split-adjusted to today. raw = adj × Π(to/from) over the chain's later splits.
  - Checks: NVDA 2024-06-07 raw 1208.88 ✓, 2021-07-19 raw 751.19 ✓; GE 2021-07-30 12.95 → 08-02 100.60 (1:8) ✓.
  - Market caps: AAPL 2024-06-07 $3.02 T ✓, NVDA $2.97 T ✓, GE 2021-07 $114 B ✓.
- **Shares:** XBRL exists from ~2009-11, so mcap / rotation are blank before that (usable on 47 % of rows).
  - Blanked: ADRs (the ADS ratio is unknown), counts older than 500 days (AXG 801 d missed later dilution), and < 10 k or > 50 B shares.
- **Freshness:** the SEC bulk files are from 2026-10-28. Descriptive windows end 2026-10-23 until the first `update` run.
- **First live update 2026-12-11** (`update_1211.out`): 30 daily indexes from 10-22, 6,426 known + 834 unseen CIKs →
  +21,801 filings (last accepted 2026-12-11 07:35 ET), 207 new listed CIKs, +3,648 share counts (frames CY2026Q3I/Q4I).
  - Fixed on that run: a missing Archives file (holiday index, 11-11 Veterans Day) answers 403 S3 "AccessDenied", not 404 →
    now skipped instead of aborting.
  - Fixed right-edge lookahead: a filing accepted after the close of the LAST lake day (or a share count filed after it) was
    clipped onto that last session (NTHI 8-K accepted 12-10 17:00 showed on the 12-10 row). It now keeps its future day and
    no lake row sees it until that session exists. History before the last lake day was never affected (the descriptive
    window ended 10-23, filings then ended 10-28).
  - CONTRACT.json now carries `filings_last_accept_et` (sec_submissions_asof is only the bulk-zip date).
- **Prior studies on SEC events** (autoresearch, Book60, eligible universe): AR_013 13D NULL, AR_014 NT STOP,
  AR_019 SEO 424B STOP, AR_023 PIPE 3.02 STOP, AR_025 1.02 STOP, AR_026 5.02 STOP. Those asked about 60-day drift after
  an event. This store asks about direction after (and before) a +20 % day on a 1-5 day horizon, in all price bands.

## SEC_GAINERS_DESC_V1 — descriptive results (describe.py → describe.out / describe.json)

Window 2004-01-02 .. 2026-10-23. Universe: CS / CS* / ADRC, raw prev close ≥ $0.10, $-volume on t ≥ $100k, no reverse
split in the last 5 days. Status: **description, not a verdict.** About 30 states were looked at, so any one of them needs a sealed study.

**A. After a +20 % day** (75,162 events, 5,692 days, 10,863 chains, 89 % mapped)
- All gainers: next 5 closes median −5.1 %, trimmed mean −3.0 %, P(close t+5 < close t) 61.7 %.
- Δ = the state minus the rest inside year × raw band × gain bucket × ATR tercile, trimmed %, 95 % month-cluster CI.

| state at close t | n | c5 median | P(fade) | Δ c5 | years −/+ |
|---|---|---|---|---|---|
| 8-K/6-K filed on t | 14,639 | −1.2 | 55 % | **+1.8** [+1.3,+2.3] | 2/21 |
| — 8-K 2.02 results on t | 5,429 | −0.2 | 51 % | +2.7 [+2.1,+3.4] | 2/21 |
| — 8-K 1.01 agreement on t | 3,514 | −0.2 | 53 % | +2.3 [+1.6,+3.1] | 4/19 |
| rotation(t) < 0.3 | 28,296 | −3.3 | 59 % | +2.4 [+1.8,+3.0] | 2/15 |
| mcap $50-300M | 12,412 | −3.6 | 58 % | +2.1 [+1.5,+2.8] | 2/14 |
| SHELF effective ≤ 3 y | 35,710 | −5.6 | 62 % | −0.1 [−0.7,+0.3] | 13/8 |
| S-1/F-1 effective ≤ 1 y | 14,291 | −9.2 | 68 % | −1.3 [−2.2,−0.6] | 14/7 |
| registration pending | 4,766 | −8.8 | 66 % | −1.8 [−2.8,−0.8] | 20/3 |
| foreign filer (6-K / 20-F) | 9,625 | −8.6 | 67 % | −1.8 [−2.4,−1.1] | 20/3 |
| reverse split 6-365 d | 8,492 | −11.8 | 70 % | −2.5 [−3.5,−1.6] | 11/7 |
| mcap(t−1) < $10M | 6,942 | −13.0 | 73 % | −2.8 [−3.6,−1.9] | 15/1 |
| shares < 5M | 5,381 | −12.2 | 72 % | −3.2 [−4.4,−1.8] | 13/3 |
| rotation(t) ≥ 3 (float traded 3×) | 4,294 | −17.6 | 75 % | **−4.1** [−5.3,−2.8] | 11/1 |

- The hypothesis offered to the user before the run, "effective shelf → fade", is **not** supported: Δ −0.1.
- What sorts follow-through is (a) a disclosed reason filed on the day and (b) size and rotation.
- The fade-side states overlap heavily: tiny float, huge rotation, recent reverse split and foreign filer are one
  micro-cap pump cluster, not independent effects.
- Even the best group's median stays ≤ 0. This separates gainers that hold from those that fade. It does not find gainers
  that keep rising.

**B. Before the spike** (any day, 27.6 M rows; base P(+20 %) 0.226 %, P(−20 %) 0.142 %)
- No state is directional. The best UP/DN ratio is 1.12 (mcap $10-50M); everything else is ≤ 1.08.
- The explosive states lean DOWN:
  - filing on t: UP/DN 0.63 (2.02 results 0.55);
  - rotation ≥ 3: UP lift 7.0 vs DN lift 19.1 (ratio 0.37);
  - reverse split: 0.76; registration pending: 0.75.
- This is the same law as CHARGED / GAINERS_PRE: energy forecasts size, not sign.

## 12-10 gainers after the update (`check_gainers_1210.py` → `.out`, descriptive)

- 6/28 (21 %) had an 8-K/6-K knowable in the 12-10 session — the same share as all 75 k historical gainers (19.5 %);
  the base rate on any mapped day (2025-26) is 5.3 %. So a filing makes a spike ~4× likelier, but 4 of 5 spikes have none.
  - Same-session filings: TOPP 1.01 · NXL 1.01+7.01 (and an S-1 on 12-08) · SPWR 1.01+3.02 PIPE with a 424B3 ·
    SDA 6-K pre-open · MATW 1.01 · TRNR 1.01+5.03.
- Supply in the days before: CNEY (+600 %) 424B5 offering + 6-K on 12-04; WHLRL 424B3 ×6 + 8-K 3.02 on 12-07/08;
  OLOX 8-K 3.02 PIPE on 12-04; NXL S-1 on 12-08.
- 11/28 had no filing at all 12-04..12-11 (YSXT +530 %, JUNS +111 % among them): no SEC catalyst is visible for them.
