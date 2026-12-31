# Brain routine backlog — one item per run, top first (2026-10-23)

Each item: what, why (evidence), done-when. The routine marks an item `[x] YYYY-MM-DD — what changed (commit)`.
The user approved the direction on 2026-10-23 ("do everything needed for the Brain"); items marked (ASK) still need
the user's explicit yes — put the question in the notes and skip to the next item.

- [x] 2026-10-23 — day-gated miner committed (routine wrote it, main session verified: the four combos rejected with reasons).
  ~~**Miner gate counts days, not trades.**~~ brain/miner.py promotes combos on trade counts; MINED_COMBO_AUDIT_V1
  (research_out/MINED_COMBO_AUDIT_V1.md) showed all four promoted combos are one day (2025-04-08: 557 of 877 fires).
  Add to the gate: ≥ 30 distinct signal days, and reject when the best single day carries > 25 % of the combo's
  summed return; compute train/verify means and lift on day-clustered means (mean of per-day means).
  Done when a dry run `mine(apply=False)` rejects M_z1gcrown_key_level / M_z1gcrown_m15_zdom / M_z9hl_conf_anyfam /
  M_z1gt36_m15_zdom with the reason, and the code is committed.
- [x] 2026-10-23 — **Retire the four single-event M_* combos**: user said yes; status retired, tier null, note added;
  miner.py now never re-promotes a retired id (done in the main session).
- [x] 2026-10-23 — **⚖️ EVIDENCE on edge fires** run in the main session (user yes): EVIDENCE_EDGE_V1 PASS (ev_n ≤ 1
  −4.37 pp vs rest, VERIFY, every year; 0.23 % of fires) → gate_evidence now VETOES at ev_n ≤ 1; 5+ stays report-only.
  research_out/EVIDENCE_EDGE_V1.md.
- [x] 2026-10-26 — revalidate() rewritten (9a268a2): trailing 12 m vs own history, day-clustered, windows end 90 d
  before as_of (censoring), one frame + one _pathsim per edge (old one timed out at 1800 s), flag-only. Dry run: 0 weakened,
  4 thin of 57 live edges. Backend restart needed for the API to use it. ~~**revalidate() cannot flag decay.**~~ brain/learn.py compares calendar-year medians 2025–2026 with history; 2025
  was strong, so 64 weekly runs all said "healthy". Change it to: trailing 12 months vs the edge's own full history,
  on day-clustered means, flag "weakened" when trailing < 40 % of history or < 0 with ≥ 20 distinct days.
  Done when `revalidate(apply=False)` runs and lists per-edge trailing vs history; committed.
- [x] 2026-10-23 — registry catch-up done in the main session (161 → 309: 12 Edge-board setups, 136 sealed results;
  report-only gate_evidence). Remaining part of the old item below is closed.
- [x] (superseded by the line above) ~~**Registry is two months behind.**~~ findings.json has nothing from September–October. Register as laws/nulls
  (type law/null, action context, status live) the sealed results the Brain should know — read each report's verdict
  table, one finding per report, no new edges: BOTTOM_EVIDENCE_V1 (⚖️ veto at 0–1 axes), RANK_V1, AUDIT_ATR_V1,
  MASS_FIRE_DAY_V1 (timing not selection), MINED_COMBO_AUDIT_V1, LIQUIDITY_V1 (NULL), SECTOR_MASS_V1 (NULL),
  LAYER_REGIME_V1 (no layer momentum). Done when brain.registry lists them and the spine still runs (dry auto_take).
- [x] 2026-10-26 — already covered: auto_close has used the ATR trail clip(12×ATR%,15,60)+60 bars since 08-06 and policy
  book_equal (26d0271) sets a hard 15 % stop from the fill; dry auto_close(apply=False): FLR/ETN/KEYS/TPC/BABA stop = 0.85×fill,
  CCSI (opened 08-07) keeps its old stop. No code change. ~~**Exit geometry mismatch.**~~ The paper book exits on a structural 4–10 % stop + fixed 25 % trail while every
  validated edge was measured on the book exit (15 % stop, trail clip(12×ATR%, 15 %, 60 %), 60 bars;
  law_exit_geometry). Make auto_close use the ATR trail for new positions (keep open positions on their own rule),
  dry-run auto_close(apply=False), commit, note it.
- [x] 2026-10-23 — **Paper loop timing** answered: pullback orders expire after **5** sessions (user: "modi 5 iyos").
  The code already had it (brain/pending.py EXPIRE_BARS = 5, live.py expire_bars 5); the "3 sessions" in this item was wrong.
- [x] 2026-10-28 — **Live heartbeat red before the morning slot** (found by the routine). Evidence: the 02:25 run's
  daily_report called heartbeat.run("morning") at 02:25, which judged today's 03:00 nightly and 11:00 brain_learn as
  "did not run today" → Heartbeat FAIL for jobs hours away. Fix: a morning check before 11:30 judges the previous
  day's slot. Dry run: 02:25 → yellow (only the real 10-27 DEGRADED nightly), simulated 12:00 → red as before.
- [x] 2026-10-29 — **FULL apply re-read a past day's decisions** (found by the routine). Evidence: on 10-29 07:15 the
  decisions file on disk was 10-26's (the 10-27 and 10-28 runs skipped 2½ as catch-ups); `fullbook apply` reads it
  without a date check, so a catch-up apply would have logged 10-26's reasons against 10-28's candidates (STT, PLPC …
  "not a candidate" errors). Fix: apply uses the decisions file only when it was written today, otherwise it only
  maintains the book (closes + fills) and says so (`decisions`). Dry run 10-29: no decisions, NEM fill (10-26) pending
  the next in-window apply. Fills/closes catch up over missed days because check_fills walks bars from the fire date.
- [x] 2026-10-30 — **Daily report dropped the Brain's own trade metrics** (found by the routine). Evidence: summary.json
  had `expected_wins 0` and `mean_pctile null` every day while execution_audit.json said 2.2 / 38.3 over the same 11
  closed trades (the closed rows were rebuilt without `expected`/`pctile`), and every closed.json `reason` was "" (read
  `exit_reason`, the journal writes `reason`). Fix: daily_report joins execution_audit per trade (ticker, opened, closed),
  reads `reason`, adds `closed_current` (6 — the trades `realized` counts; `closed_trades` 11 includes the 08-03 archive).
  Re-run: expected_wins 2.2, mean_pctile 38.3, reasons "structural stop".
- [x] 2026-10-30 — **📅 post-report gate read a frozen earnings feed** (found by the routine). Evidence: data/earnings_dates.json
  last written 2026-08-03 (max date 08-03); TT/VTR/HSY/HOOD reported Q3 this week (headlines) but days_since_report said 91.
  Cause (outside the Brain): update_db.sh refreshes it only when `date +%u` = 7, and the nightly never runs on Sunday.
  Fix: live.py leaves days_since_report unset when the feed is older than FEED_MAX_AGE_D = 10 → gate_earnings abstains;
  daily_report Data freshness WARNs "earnings_dates refreshed N d ago". Dry run: TT/NET/VTR have no key, auto_take(apply=False)
  allocates 2, no error. User said yes (10-30): update_db.sh now refreshes on Saturday (`date +%u` = 6); first run 10-31 03:00.
- [x] 2026-11-02 — **Daily report called an empty auto-take reply "OK, no candidates"** (found by the routine). Evidence:
  the 17:30 auto_take took 21 min (runs.jsonl 17:30:07 → 17:51:50); curl gave up at 260 s, the log line was empty,
  health said "Paper loop OK" and decisions.json "no candidates" while day_trace had 430 passed / 3 allocated / 3 skipped.
  (The curl limit itself was raised to 2400 s in d7fd115 by the main session.) Fix: daily_report reads the last reply
  with `_last_take`; empty / `curl exit` → Paper loop WARN and the result is rebuilt from today's day_trace.json
  (`_take_from_trace`). Re-run: WARN "backend finished (allocated 3, ordered 0)", decisions AUGO/NET/SMTC with reasons.
- [x] 2026-11-03 — **FULL candidates mislabelled STRICT's allocation** (found by the routine). Evidence: 17:30 STRICT
  queued MGNI/AAMI (day_trace "ordered"), but `fullbook candidates` at 18:25 re-ran run_universe, which skips tickers
  with a live order and hands the free order room to the next-ranked fires → `strict_allocated` = PBI/AVT/CLMT/GPRK,
  MGNI/AAMI false. The experiment cells (FULL took what STRICT did not / skipped what STRICT took) were mis-scored
  whenever candidates ran after the paper loop (11-02 log: only SMTC marked, STRICT allocated 3). Fix: candidates()
  takes the allocation from today's day_trace.json (stage ordered/allocated) when built today on the same as_of.
  Re-run: MGNI/AAMI true, the rest false. Past full_log rows were not rewritten.
- [x] 2026-11-03 — **FULL uses STRICT's slot rule** (user yes 11-03: "FULL-s mieci STRICT-is slotebis wesi"). Evidence: FULL
  counted open + pending against 10 (2 open + 8 orders) and rejected all 5 takes "no slot", while STRICT (book_equal)
  allows 20 live orders and binds the 10 slots at the fill (pending.check_fills, shared by both books). Fix: fullbook._apply
  caps live orders at policy.MAX_ORDERS under book_equal. Re-apply: MGNI/AAMI/PBI/NTNX/SCSC placed (13 FULL orders);
  dry re-run places nothing twice. The first apply's 20 "no slot" log rows were removed (kept the later entry per ticker).
- [x] 2026-11-05 — **Heartbeat called a stalled routine "published"** (found by the routine). Evidence: the 11-04 18:15
  run rebuilt summary.json at 18:29 (step 1), then waited until 06:41 the next morning (FULL decisions, stories and the
  dashboard publish were all missed), yet the 19:45 heartbeat said "routine published 18:29". It only checked when
  summary.json was written. Fix: heartbeat._routine also needs notes_today.json written today with notes dated today
  (step 4, written only by the routine itself). Replaying 11-04 19:45 now gives red: "started 18:29 but wrote no notes today
  — stalled before step 4".
- [x] 2026-11-06 — **Heartbeat took yesterday's late notes for today's run** (found by the routine). Evidence: the 11-04
  run finished 11-05 06:43 and its notes_today.json was dated 11-05, so the 11-05 19:45 heartbeat said "routine finished
  06:43 (notes written)" while the 11-05 18:15 run had stalled after 18:35 (it resumed 11-06 11:11, past the FULL window).
  Fix: heartbeat._routine also needs notes_today.json written at or after 18:00 today. Replaying 11-05 19:45 now gives red
  "wrote no notes after 18:00 today"; notes at 18:38 stay green.
- [x] 2026-11-11 — **day_trace blamed "free order slots" when the drawdown throttle blocked the day** (found by the routine).
  Evidence: 11-10 paper loop allocated 0 of 280 that passed the gates; every row said "ranked below the free order
  slots / portfolio room" with 8 of 10 slots used. Cause: journal.account_state drawdown 6.65 % (realized-only equity
  9,335 vs 10,000) → throttle ×0.75 holds the whole book at 75 % of equity (gross 6,970 already ≥ budget). Fix: the
  allocation loop records the binding constraint per ticker (portfolio / no full slot / drawdown throttle) and the
  heartbeat's 0-allocated line names the throttle. Dry run_universe 11-09: 280 rows now read "drawdown throttle x0.75
  (drawdown 6.7%) … book is full". Policy question (realized-only vs mark-to-market drawdown) left to the user.
- [x] 2026-11-11 — **Drawdown throttle on mark-to-market equity** (user yes: "Yes, switch to MTM"). journal.account_state
  now measures `drawdown` on realized + open positions at the latest 1D close, from a persisted `peak_equity_mtm`
  (seeded from history.json); `equity` (sizing) unchanged, `drawdown_realized` kept for the audit. Applies to both books.
  Check: STRICT 6.65 % → 0.0 % (MTM 10,227 = peak), FULL 1.4 %; dry auto_take 11-09: 0 → 3 allocated (DGII order).
  Needs a backend restart before the 17:30 paper loop.
- [x] 2026-11-11 — **FULL booked already-hit stops days late** (found by the routine). Evidence: FULL filled SMTC/DELL/SCSC
  in the 11-09 apply with fills back-dated to 11-03; their −15 % stops were hit on 11-04 (SMTC) and 11-05 (DELL, SCSC),
  but `fullbook._apply` runs `auto_close` BEFORE `check_fills`, so they stayed open until today's apply (closed 11-11,
  −284 $). Exit prices were right (stop, no gap), only the booking was late and the closed record had no exit-bar date.
  Fix: `_apply` re-runs `auto_close` when anything filled; `journal.close_position` stores `exit_date` (the bar), passed by
  `live.auto_close`. Replay on the three positions: exit_date 11-04 / 11-05 / 11-05; with a fill, auto_close runs twice.
  The live backend picks up `exit_date` on its next restart (not restarted by the routine). Open note: for book_equal the
  exit label still says "structural stop" while the level is the hard 15 % stop (label only, no money effect).
- [x] 2026-11-14 — **book_equal stop exits labelled "structural stop"** (open note from 11-11, found by the routine). Evidence:
  every fill since 10-26 carries `policy: book_equal` and stop = fill × 0.85 (pending.check_fills), yet live._auto_close
  booked a stop-out as "structural stop" (the weekly review counted FULL's 4 −15 % exits as "structural stops"). Label only,
  no money effect. Fix: the exit reason is "hard stop -15%" when the position's `policy` is book_equal; pre-switch positions
  keep "structural stop". Dry run: real book 8 open, nothing closes; forced stop hit → "hard stop -15% (gap)" for a
  book_equal position, "structural stop (gap)" without `policy`. Live backend picks it up on its next restart (not restarted).
- [x] 2026-11-18 — **Edge fires on unadjusted split bars** (found by the routine). Evidence: today's FULL candidate SENEA
  (⚡G3-Abs, fire 11-17) — the 1D store goes close 179.31 (11-16) → open 35.57 (11-17), ratio 5.04 = an unadjusted 5:1
  split; the "gap" and every level on it are artefacts. A scan of the live frame finds 11 tickers with a split-sized gap
  (≥ 1.8×, within 4 % of 2-20:1 or inverse) in their last 10 bars (SENEA, EMBJ, CDLR, NCI, OMH, SMX, …). Fix: live._bar_states
  sets `split_seam`, gates.gate_split_seam vetoes it (data-integrity veto, GATE_MODE "veto", no edge claim). Dry run:
  SENEA / EMBJ veto, TXG / KN pass; auto_take(apply=False) still allocates. The store itself (outside the Brain) still needs
  re-basing. Live backend picks the gate up on its next restart (not restarted by the routine).
- [x] 2026-11-19 — **Setup-drift health stayed FAIL after the user paused the broken setup** (found by the routine). Evidence:
  engulf_absorb_rev is 🔴 broken in drift.json but overrides.json holds the user-approved pause (mult 0, 11-18) and
  gates.gate_override vetoes every fire of it; daily_report still counted every 🔴 as FAIL, so health was FAIL on 11-18/11-19
  and ROUTINE step 3 (backlog only when not FAIL) was blocked. Fix: a 🔴 setup with an approved ×0 override is shown as
  "×0 ✅ (approved …)" and no longer FAILs (same rule the 🟡 ×0.5 cuts already had). Re-run: Setup drift FAIL → OK, status OK.
- [x] 2026-11-20 — **📙 Shadow closed-only stats are right-edge censored** (found by the routine). Evidence: shadow.json by_class
  passed n 101 = 100 % −15 % stop-outs (median −15.0, win 0 %), by_rank_fifth all ≈ −15 — with a 60-bar time stop and an ATR×12
  trail only stops can close in the first weeks, so the closed sample is a stop sample, not the book's result (and loop-closer R3
  at ≥ 30 days would read it). Fix: shadow.summary adds `by_class_mtm` (closed realized + open marked to last close, same day-
  clustered _agg, pnl at $1k notional) and `censoring` {closed_stopouts_pct, note}. Re-run: passed MTM −4.13 day mean (−0.59 vs
  SPY, n 736, 14 d), vetoed −2.34 (+1.14 vs SPY). Monitor rules unchanged (written before data; changing them = user decision).

- [x] 2026-11-23 — **Drift "lift" proposals said "recovered" while the setup was still negative** (found by the routine).
  Evidence: drift_lift_d_l1_reversal / drift_lift_t1_rs_dip read "🟢 … გამოსწორდა" but post-registry means are −0.68 / −0.18
  (11th / 18th percentile of own runs) — V2 🟢 only means "no longer significantly below own runs", 5 days after the user
  approved the ×0.5 cuts (11-18). Fix: loopclose writes "აღარ არის სანდოდ სუსტი, მაგრამ ჯერ კიდევ მინუსშია (post) — მოვხსნათ
  თუ დაველოდოთ?" when post mean < 0; the rule that raises the proposal is unchanged (user decides). Re-run: both open texts updated.

- [x] 2026-11-24 — **STORIES.md never named the prediction key** (found by the routine). Evidence: the playbook lists
  `close_below {level, bars}` etc. but not the dict key; brain/stories.py validates `p["kind"]`, and today's run first wrote
  `type` (would have been rejected by `record`). Fix: STORIES.md step 3 shows the exact shape (`{"kind": …, "level": …, "bars": …}`)
  and that a wrong key is rejected. Verified: `stories record` → added 20, errors []. Doc-only change.
- [x] 2026-11-26 — **Paper loop fired before the data SSD was mounted** (found by the routine). Evidence: the Mac slept through
  the 11-25 18:35 slot, launchd (ny_jobs) fired paperloop + heartbeat_day on wake at 23:32 (14:32 ET), and both auto-close and
  auto-take failed with `studio_analytics.duckdb … does not exist` (data → /Volumes/QUANT_RESEARCH, not mounted yet); the
  19:15 routine did not run either. The 11-24-bar auto-take is lost (the next in-window run catches fills/exits up from bars).
  Fix: paper_loop.sh waits for the volume in the mount table (no TCC file access), ≤ 30 min and never past 23:50, then skips
  with "data volume … not mounted after N min — skip"; daily_report + heartbeat name that skip instead of a generic IO error.
  Verified: bash -n; mounted → proceeds; fake volume with 0-min bound → skip line + "paper_loop done", no API call.
- [x] 2026-11-26 — **Paper-loop health showed the start time of a run that waited for the nightly** (found by the routine, 19:29 run).
  Evidence: 11-26 loop started 05:18, waited 387 min for update_all.sh, did auto-close/auto-take at 11:46 — health.json said
  "last run 2026-11-26 05:18:57", which reads as the pre-nightly (stale-data) time. Fix: daily_report names the "paper_loop done"
  time and the wait. Re-run: "last run 2026-11-26 11:46:57 (started 05:18:57, waited 387 min for the nightly)". Report-only change.
- [x] 2026-11-27 — **Heartbeat red on the day after Thanksgiving** (found by the routine). Evidence: health.json Heartbeat FAIL
  "nightly update did not finish today (last DONE 2026-11-26)" + stores/brain_learn "not rebuilt today" on 11-27, but 11-26 had no
  NYSE session, so no nightly / brain_learn was due. Cause: heartbeat.run morning checks were keyed on Tue-Sat weekdays. Fix:
  due iff `is_session(today-1)` (morning) and the evening re-check likewise. Verified: 11-27 11:40 → green; 11-24/11-25/11-30 green;
  11-28 (after the 11-27 session) still red when nothing ran. Commit e2b32b77.
- [x] 2026-11-27 — **FULL log held 11-24's decisions twice** (found by the routine, weekly review). Evidence: full_log.json 260
  entries, 20 (date, ticker) duplicates all on 11-24 (second copies "already open/pending" from a repeated in-window apply), so
  status / weekly / decision-audit counts were inflated. Fix: fullbook.apply dedupes on load and logs one entry per (date, ticker);
  dedupe_log() cleaned the file (260 → 240). Commit 7edf1a49.
- [x] 2026-11-30 — **Dossier headlines carried no dates, so years-old news read as current** (found by the routine, via the critic).
  Evidence: every `headlines[].date` in full_candidates.json was "" — dossier._news read `published_utc / published / date`,
  the app feed's key is `published_at`. LPG's 8 headlines were 193-783 days old (2024 conference notices, a 2024 "Strong Sell"),
  yet today's FULL take was flagged `news_positive` on them; the critic and story packs passed bare headline strings.
  Fix: dossier reads `published_at` and adds `age_d`; critic_pack / stories pack prefix each headline with its date.
  Verified: LPG 2026-05-21 (193 d) … 2024-10-08 (783 d), PSX 3-10 d, NEO 7-97 d. Today's full_candidates.json was built
  before the fix (its decisions stand); from the next run a headline older than ~30 d is background, not a news flag.
- [x] 2026-12-01 — **URBN dossier said 82 days since report while Q3 was reported 11-25** (found by the routine, FULL review).
  Evidence: full_candidates.json URBN `days_since_report` 82, headlines 11-25 "URBN Q3 Earnings Beat Estimates"; the report-date
  feed (refreshed 11-28, fresh by FEED_MAX_AGE_D) has URBN 2026-04-01 / 06-09 / 09-09 only — the 10-Q dates; the 8-K item 2.02
  release dates are missing for this ticker, so the 📅 window lags the real report by ~2 weeks and then reads ~80-90 d.
  Cause is OUTSIDE the Brain (the feed builder) — not changed. Brain side: no code change (the gate acts only ≤ 5 d, URBN is
  6 d past, so today's gate result is unaffected); FULL skipped URBN and said why. Proposal for the user is in the notes.
- [x] 2026-12-03 — **📅 days_since_report read ~90 d for reports after the weekly feed refresh** (found by the routine, FULL review).
  Evidence: CRDO dossier `days_since_report` 91 while the headlines say it reported 12-01/12-02 ("Why Credo Stock Tumbled Today");
  data/earnings_dates.json was refreshed 11-28 (5.7 d, fresh by FEED_MAX_AGE_D 10) and its last CRDO date is 09-02. Every report
  between the weekly refresh and the last bar is invisible, so exactly the stocks most likely inside the ≤ 5 d post-report window
  read "~90 d". Fix (brain/live.py): when the computed value is ≥ REPORT_DUE_D (80) and the last bar is after the feed's refresh
  day, the key stays unset (gate_earnings abstains, the dossier shows none) instead of a wrong number. Verified: CRDO 91 → unset,
  URBN → unset, ALAB 28 / ANDG 20 / CNK 29 unchanged. gate_earnings is report-only, so no size changes. The backend process picks
  it up at its next restart (not restarted today: report-only effect); CLI fullbook/critic packs use it from the next run.
- [x] 2026-12-04 — **📅 a report released after the weekly feed refresh is invisible below REPORT_DUE_D too** (found by the
  routine, FULL review). Evidence: VEEV dossier `days_since_report` 27 while the headlines dated 12-03 say "Veeva Systems (VEEV)
  Surpasses Q3 Earnings and Revenue Estimates"; data/earnings_dates.json (refreshed 11-28) has VEEV's last date 2026-11-06 (a
  filing date), so the 12-01 fix (≥ 80 d → unset) does not catch it. Fix (report-only, FULL side): brain/dossier.py
  `report_headline_age()` finds the newest headline that reads like the company's OWN quarterly result (names "(TK)" or the
  company's first name word; previews / "to report" excluded) and, when it is newer than the feed value, adds
  `state.report_headline_d` + `report_note`; brain/critic_pack.py passes `report_age` to the critic. gate_earnings and STRICT
  are unchanged (they keep the feed value). Verified on today's 20 candidates: only VEEV triggers (27 → headline 1 d); PHR's
  "Misses Q3" headline in VEEV's feed is ignored (other ticker); a "to report … what to expect" headline is ignored.
- [x] 2026-12-07 — **Thin names' gate state rides a gappy series; < 60 kept bars = no state at all** (found by the routine,
  FULL review: FMAO's dossier state was `{}` and its gate trace "0 applied, 24 abstained" → gates ×1.0, a BIGGER multiplier
  than the gated banks next to it at ×0.25-0.6). Cause: edge_replay._pull keeps a bar only when that day's close·volume ≥ $3M,
  so `_bar_states` (EMAs, ret20, rs_age, and the frame's rs_intact / lead_in_lag) runs on holes. Counted in the DB for today's
  20 candidates over the last 60 sessions: FMAO 7, PLBC 35, BWFG 39, ACNB 45, ALRS 48, CHMG 51 kept (5 y: BWFG 129 of 1,309).
  Fix (report-only, Brain side): `brain.live.frame_coverage()` measures the share of the last 60 market sessions in the frame;
  the dossier adds `state.frame_cov` (+ `frame_note` below 0.9) and the critic pack passes `frame`. _bar_states / gates /
  STRICT unchanged. Verified: FMAO 0.12, BWFG 0.65, PLBC 0.58, VEEV 1.0 = the DB counts.
- [x] 2026-12-14 — **📅 headline cross-check took another company's estimate-cut headline for a quarterly result** (found by
  the routine, FULL review + critic). Evidence: CNI's dossier said `report_headline_d` 12, "result headline 12 d old; feed has no
  date" and CP's "12 d old; feed says 43 d" — both from "Canadian Pacific EPS Estimates Southbound: Should You Avoid the Stock?"
  (12-02): an estimate-revision article, and for CNI another company (name word "Canadian"). The critic downsized CNI citing that
  note. Fix (brain/dossier.py, report-only): a bare "EPS … estimates" no longer counts as a result (a beat / miss / top verb or
  "Q3 … earnings" is needed); "since last / third-quarter earnings …" look-backs and "estimates southbound / revised / cut" are
  excluded; a generic first name word (Canadian, American, United, First, National …) needs the second word too. Verified on
  today's 20 candidates: CNI 12 → none, CP 12 → 47 (its real Q3 line, older than the feed → no note); VEEV 12-03 test line still 1 d,
  FBIZ / UFCS result lines still match, CGNX's line in AME's feed ignored. Today's CNI downsize stands (its feed date IS missing).
- [x] 2026-12-15 — **summary.full_equity was realized-only while every other equity is marked to market** (found by the
  routine). Evidence: today's summary said FULL 9,546.33 (start + realized) next to STRICT 9,706.94 (MTM), while compare.json /
  history.json showed FULL 9,388.50 (MTM) — the summary over-stated FULL by the open loss (−157.83). Also `candidates` is
  n_allocated, so the summary read "0 candidates" on a day the rule book saw 20 (all blocked by full slots). Fix
  (brain/daily_report.py, report-only): `full_equity` = account_state's `equity_mtm` (realized kept as `full_equity_realized`);
  new `eligible` = full_candidates.json `n` when its as_of equals the paper loop's. Verified: full_equity 9,388.5 = compare row,
  eligible 20, candidates 0. No other reader of full_equity in backend/ or frontend/.
- [x] 2026-12-17 — **Paper loop skipped a whole day on a busy (not down) backend** (found by the routine). Evidence:
  sachoki_paperloop.log 18:37:18 "backend :8080 down — skip", yet the backend (pid 15289) had run since 12-16 22:29; its log
  shows a UI tab polling /api/premarket in 200-ticker batches and apscheduler "_insider_daily … missed by 0:03:02" at 18:33 —
  the single 5 s /regime probe timed out. Fix (paper_loop.sh): up to 10 probes, 30 s timeout, 60 s apart (≈ 15 min, never past
  23:50); daily_report.py / heartbeat.py also read the new "not answering after N probes — skip" line as a skip. Verified: dead
  port → 10 probes then skip (exit 0); live :8080 → passes first probe; the routine re-ran the loop at 19:29 (auto-close kept 10,
  auto-take 0 allocated — slots full; e1book + slotbook booked 12-16). The premarket flood itself is UI scope (notes).
- [x] 2026-12-21 — **Critic pack showed a stale next-report date for one take and none for the rest** (found by the routine's
  critic). Evidence: critic_pack.json CCSI "Next report ≈ 2026-11-04 … outside the 60-bar hold (to ≈ 2026-11-02). Last filed
  2026-08-06" — the answer of catalyst_CCSI from the August position (valid_until 2026-11-08), picked by ticker with no date
  check; the 7 other takes had next_report None (no request). Fix (brain/critic_pack.py, report-only): a catalyst answer is
  used only while valid_until ≥ today; otherwise a fresh brain.answers.next_report() estimate on the SEC feed with the hold =
  today + 87 calendar days. Verified on today's 8 takes: CCSI 2027-02-09, APOG 2027-01-06, others 2027-02-03..02-25, all inside
  the hold. Today's critic verdicts were made on the old pack (none cited the report date); they stand.
- [x] 2026-12-22 — **Execution audit said its order history starts today** (found by the routine). Evidence:
  execution_audit.json `order_history_note` read "ledger (from first run 2026-12-22)": the code printed date.today(), while the
  ledger's first pending-file order is from 2026-10-24, so every daily report claimed a one-day history. Fix
  (brain/execution_audit.py, report-only text): new `ledger_start()` = earliest `seen` among orders recorded from a pending file.
  Verified: full audit re-run → "(from first run 2026-10-24)"; fill / trade numbers use the same code as before.
- [x] 2026-12-23 — **Heartbeat / health said "all checks green" after a nightly with four failed stages** (found by the routine).
  Evidence: sachoki_update.log 12-23 — analytics lake (OSError 5 while writing on the QUANT_RESEARCH SSD, then PermissionError 13),
  T/Z arrows, T/Z 4H·1H arrows and quiet box all "⚠ … failed (yesterday's stays)", yet update_all.sh ends "STATUS: PASS" for
  non-critical stages and both checks read only that word. Fix: new `heartbeat.nightly_failed_stages()`; PASS + failed stage(s) =
  yellow / WARN with the stage names (heartbeat.py, daily_report.py). Verified on the log since 11-20: of the 20 PASS nights only 12-23
  is flagged. Follow-up same evening: a clean same-day re-run (sachoki_lakeheal_YYYYMMDD.log, last mark "=== end fail=0") turns it
  green again as "healed HH:MM" — 12-23 was healed 17:40. The SSD error itself is outside the Brain (notes).
- [x] 2026-12-25 — **A missed evening routine was invisible the next day, and a full book read as "no fills — check the pullback rule"**
  (found by the routine). Evidence: the app failed to start the 12-24 19:28 run (list_task_runs: skipped, start_failed), so FULL has
  no 12-24 decisions; only that evening's heartbeat was red, the 12-25 health.json had no line about it. The same heartbeat's yellow
  "orders placed on 5 session(s) … none filled in 15 sessions" was false: STRICT has held 10/10 since 12-03 and the paper-loop log
  shows 28 orders expired as "filled on … but all 10 slots are taken". Fix (report-only): `heartbeat.full_missed()` + a "FULL
  decisions" row in health.json (WARN while a missed session is within the last 5); `_fills` is green when slot-blocked fills prove
  the rule works. Verified: 12-24 → green with 28, same log without those lines → still yellow; full_missed 12-25 → 12-24 only.
- [x] 2026-12-29 — **A heartbeat after midnight Tbilisi judged the wrong day and read green** (found by the routine). Evidence: the Mac
  slept through 12-28; on wake at 00:56 (15:56 ET) ny_jobs started the paper loop and the evening heartbeat together. `mode=auto` took
  hour 0 as "morning" and answered "no nightly expected — all green", with the 19:15 routine not run and no FULL decisions. Fix
  (brain/heartbeat.py, report-only): an auto run before 02:00 after a session is that session's evening check; a loop started
  00:00-05:59 belongs to the previous day (so it cannot stand in for the next evening's loop); a loop started < 60 min ago = yellow
  "still running", not red. Verified by replay: 12-29 00:56 → evening, red (routine) + yellow (FULL); 12-25 11:32 and 12-26 00:30
  stay morning / green; only the late loop in the log → 12-29 evening red. Live in the backend after its next restart.
- [x] 2026-12-29 — **A late report was projected a whole quarter ahead** (found by the routine). Evidence: answer ledger, KDP
  asked 11-01: "next report 2027-02-23", it reported 11-03 (err -112 d). next_report() dropped the year-ago date once it was > 3 d
  past, filed or not. Fix (brain/answers.py, critic_pack.py; report-only): `sec_overdue` = that date passed 4-10 d before a feed
  ≤ 3 d old and nothing filed → due any day. Replay 2025-26, every 4th ticker, weekly: overdue cases within 7 d 80 % / 73 % (feed
  0 / 1 d old) vs 9 / 14 % before; with a feed ≥ 5 d old the rule is WORSE than the old one, so it is off there (off today: 10.6 d).
  Also daily_report.py: feed age compared as a fraction like live.py (10.6 d = gate abstains, health had said OK). KDP replay → 11-02.
- [x] 2026-12-30 — **Heartbeat read a routine that is still working as "stalled"** (seen 2026-12-29 19:34: red 5 min after the
  19:29 start). Fix (brain/heartbeat.py, report-only): started < 45 min ago and no notes yet = yellow "still running". 45, not the
  loop's 60: the only evening check is 20:30, and with 60 a run that starts after 19:30 and stalls would read yellow there.
  Verified by replay: 12-29 19:34 → yellow; the 11-05 stall and a 19:29 start at 20:30 → red; not run → red; finished → green.
  Live in the backend after its next restart (not restarted by the routine).
- [x] 2026-12-31 — **"Insider buys in 180 days" counted every buy the app has cached** (found by the routine). Evidence: CHD showed 3,
  all from 2025-08; the endpoint's `lookback_days` bounds only what it fetches, not what it returns. Fix (brain/dossier.py, FULL
  dossier + critic pack only, no gate uses it): the 180-day window is applied in `_insider`, each buy carries `age_d`, the newest
  older one is `last_older_buy`. Verified on today's 20: CHD 3 → 0, VFC 3 → 2, the rest unchanged. Of the 28 past decisions flagged
  `insider_buy`, 2 had no buy in the window (MU 11-02: last 2026-01-14; CAKE 12-15: last 2018-03-12), both takes; log left as is.
- [ ] (ASK) **What should STRICT do with a gappy / stateless candidate?** Options: (a) treat all-abstain (no state) as ×0.5
  not ×1.0, (b) skip candidates with frame_cov < 0.5, (c) compute the Brain's own keys on the ungapped 1D series (needs no
  edge_replay change for EMAs/ret20/rs_age; the frame's rs_intact / lead_in_lag would still be gappy). Sizing / candidate
  policy = the user's decision; proposal is in the notes of 2026-12-07.
