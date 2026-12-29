#!/bin/bash
# update_all.sh — hands-off FULL daily refresh (no manual intervention):
#     1D bars + enrichment  +  ULTRA screener rescan      [via update_db.sh]
#     1h + 4h + 1w intraday/weekly DBs                     [update_intraday_db.py]
#
# Built for launchd (com.sachoki.dbupdate) — runs Tue–Sat 01:00 local, i.e. just
# after each US market close (00:00–01:00 GET) + settle. MASSIVE only; never yfinance.
# Server-side single-writer endpoints → no DB lock conflicts with the live backend.
#
#   Manual run:        ./update_all.sh
#   Skip intraday:     NO_INTRADAY=1 ./update_all.sh
#   Skip ULTRA rescan: NO_RESCAN=1   ./update_all.sh   (passed through to update_db.sh)
#   Log:               ~/Library/Logs/sachoki_update.log
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# node for the esbuild/JS steps (⟲ TURN/ROW, V4 history). launchd starts this script with a bare PATH that has
# no nvm, and both steps failed every night with "No such file or directory: 'node'" (seen 2026-10-06/07).
NODE_DIR=$(ls -d "$HOME"/.nvm/versions/node/*/bin 2>/dev/null | sort -V | tail -1)
[ -n "$NODE_DIR" ] && export PATH="$NODE_DIR:$PATH"

cd "$ROOT"
PORT="${BACKEND_PORT:-8080}"
LOG="$HOME/Library/Logs/sachoki_update.log"
LOCK="${SACHOKI_UPDATE_LOCK:-/tmp/sachoki_update.lock}"      # the env override is for tests/test_update_all_orchestration.sh only
mkdir -p "$(dirname "$LOG")"
# All output goes through a secret scrubber (2026-10-24): requests errors print the full Massive URL incl.
# apiKey=…, and the nightly's python steps are separate processes, so redact at the stream (covers print()
# and tracebacks too). Same pattern as backend/secrets_env.py.
exec > >(sed -l -E "s/([Aa][Pp][Ii][_-]?[Kk][Ee][Yy]|[Aa][Pp][Ii][_-]?[Tt][Oo][Kk][Ee][Nn]|[Tt][Oo][Kk][Ee][Nn])=[^&[:space:]'\")]+/\\1=<redacted>/g" >> "$LOG") 2>&1

# ── single-instance guard (skip if a prior run is still going) ─────────────────
if [ -e "$LOCK" ] && kill -0 "$(cat "$LOCK" 2>/dev/null)" 2>/dev/null; then
  echo "$(date '+%F %T')  ⏭  update already running (pid $(cat "$LOCK")) — skip"; exit 0
fi
echo $$ > "$LOCK"
trap 'rm -f "$LOCK"' EXIT

echo ""
echo "════════════════ $(date '+%F %T %Z') START full daily update ════════════════"

# ── wait for backend (separate launchd agent; allow time after a reboot) ───────
up=0
for i in $(seq 1 30); do
  if curl -sf --max-time 5 "http://127.0.0.1:$PORT/api/studio/incremental-update/status" >/dev/null; then up=1; break; fi
  echo "  waiting for backend :$PORT … ($i/30)"; sleep 10
done
if [ "$up" != "1" ]; then echo "❌ backend :$PORT not responding — aborting"; exit 1; fi

# ── PIPELINE STATUS MODEL (2026-09-22) ────────────────────────────────────────────────────────
# The 09-22 run showed the cost of `critical_command || echo "⚠ failed"`: the dual writer's trust
# gate returned NOT PASS and exited 2, the `||` turned that into one line of text, and EIGHT
# downstream stages then built a derived layer on a store the gate had just refused to certify.
# That night the NOT PASS was a false alarm, so nothing was actually corrupted — but on a real
# key_difference < 0 the same path would have propagated the damage everywhere.
#
# "Stop everything" is the wrong fix too. The options snapshot has NO history API, so killing the
# run on an unrelated 1H/4H fault would turn one failure into two, and the second one permanent.
#
# So: DEPENDENCY-AWARE FAIL-CLOSED. Stages that READ the 1H/4H canonical are skipped when the
# writer's gate fails; stages that do not are unaffected and still run. The dependency list is
# MEASURED, not assumed — lbal_build ATTACHes studio_1h for its L-VX 60m counts and anatomy_build
# opens it for the 1H session shape, so both are dependents even though they look like 15m jobs.
#
#   PASS      everything required ran
#   DEGRADED  the 1H/4H trust gate failed, its dependents were skipped, independents all ran
#   FAILED    orchestration itself broke, or a time-critical independent capture failed
INTRADAY_TRUSTED=1        # until the dual writer's gate says otherwise
DEGRADED=0
FAILED=0
SKIPPED=""

# ── [1/2] 1D bars + ULTRA screener rescan (all 3 universes) ────────────────────
echo "──── [1/2] 1D + ULTRA  (update_db.sh) ────"
#   2026-11-24: a non-zero update_db.sh (1D delta worker SIGBUS, no bars written) only echoed a
#   warning, so the run ended "STATUS: PASS" while every 1D-derived store was rebuilt on the old
#   bars — and the lake contract's bars_fresh could not see it either (lake == app DB, both stale).
#   No fresh 1D bars = the whole night is stale → FAILED, with the reason in the final line.
if ! BACKEND_PORT="$PORT" ./update_db.sh; then
  echo "  ❌ update_db.sh returned non-zero — 1D bars NOT updated; marking the run FAILED"
  FAILED=1; FAIL_REASON="${FAIL_REASON:+$FAIL_REASON; }1D delta failed (bars not updated)"
fi

# MOVED AHEAD OF [2/2] (2026-07-28): options have NO history API, so a day missed here is
# gone FOREVER — and that is not hypothetical: the 07-27 snapshot was lost when the nightly
# hung in the ULTRA re-scan, which used to sit between the delta and this call. The logger
# needs the FRESH bars (latest_edges_map(build=True) reads today's fires), so it cannot move
# to the top — but it can run the moment the 1D delta is in, ahead of the slower intraday
# phase. Non-fatal and isolated either way.
# reconciled. derive_intraday still builds 30m/2h and the 15m-enriched top-up below.
if [ "${NO_INTRADAY:-0}" != "1" ]; then
  cd "$ROOT/backend"
  # 1w gating (2026-07-07): the weekly bar only COMPLETES at the Fri US close, so a mid-week
  # 1w refresh just re-fetches a still-forming bar (~30-67min, the slowest step, for no gain).
  # The launchd job runs Tue-Sat local (after each US close); the Sat-local run = Fri US close
  # = week done → run 1w only then. Override any day with FORCE_1W=1.
  # NIGHTLY INTRADAY V2 (2026-09-21): ONE 30m fetch per ticker at 90 days builds BOTH 1h and 4h.
  # The old loop ran update_intraday_db once per timeframe and each run did its own fetch, so it
  # made 6,406 ticker FETCHES a night at FETCH_DAYS = 15 — a window far too short for a Wilder-14
  # (4H got ~22 bars against the ~81 the seed needs, leaving stored rsi_14 off by a median of 9.6
  # points). --dual satisfies both timeframes with one 90-day window and HALVES the ticker fetches
  # to 3,203. The old per-TF invocations are REMOVED, not left alongside: running both paths would
  # re-fetch and re-write the same rows twice.
  #   MEASURED ON THE FIRST LIVE RUN (2026-09-22): 3,203 ticker fetches -> 3,227 HTTP requests and
  #   346.8 MB. Only ~24 tickers needed a second cursor page, so HTTP requests track ticker fetches
  #   almost exactly and they halve too (the old path's ~6,406 one-page fetches -> 3,227).
  #   An earlier note here predicted ~6,400 requests. That was extrapolated from AAPL alone, which
  #   is atypical: its extended-hours activity gives 1,990 rows over 90 days and needs two pages,
  #   while most tickers stay under the page cap. n = 1 is not a fleet measurement.
  #   Bytes DO rise (~64k -> ~108k per ticker): that is the 90-day warm-up's price, paid on purpose.
  #   The sanity check that the old path is really gone stays TICKER FETCHES ~3,203 and ONE dual
  #   block in this log instead of two per-TF ones.
  echo "──── [2/2] 1h+4h dual update  ($(date '+%T')) ────"
  # THE TRUST GATE. `if` instead of `||` on purpose: the writer's exit code has to be able to
  # change what happens next, not merely leave a sentence in the log.
  if .venv/bin/python update_intraday_db.py --dual --workers 8; then
    INTRADAY_TRUSTED=1
  else
    rc=$?
    INTRADAY_TRUSTED=0
    DEGRADED=1
    echo "  ⛔ 1H/4H TRUST GATE FAILED (exit $rc) — every stage that READS the 1H/4H canonical is"
    echo "     SKIPPED this run. Independent and time-critical stages continue below."
  fi
  if [ "$INTRADAY_TRUSTED" = "1" ]; then
    for tf in 1h 4h; do
      # forward labels (fwd/mfe/mae = N BARS ahead) for Studio analytics — idempotent,
      # fills only rows where fwd_5d IS NULL (new bars from the update above)
      .venv/bin/python backfill_intraday_fwd.py "$tf" || echo "  ⚠ $tf fwd backfill failed"
    done
  else
    echo "  ⏭  skipping 1H/4H forward labels — they read the untrusted canonical"
    SKIPPED="$SKIPPED fwd-labels"
  fi
  # 1w still runs on its own path — the weekly bar only COMPLETES at the Fri US close, so a
  # mid-week refresh just re-fetches a still-forming bar. Sat-local run = Fri close = week done.
  # 2026-12-27: a week can end before Friday (25 Dec 2026, 1 Jan 2027 = closed): there is no Sat-local run then and the week was never loaded.
  # So ask the exchange calendar whether the newest closed session ended its week; if that check itself fails, the old Saturday rule decides.
  .venv/bin/python -W ignore week_box.py --week-over 2>/dev/null; WEEK_RC=$?
  if [ "$WEEK_RC" = "0" ] || { [ "$WEEK_RC" != "3" ] && [ "$(date +%u)" = "6" ]; } || [ "${FORCE_1W:-0}" = "1" ]; then
    echo "──── [2/2] 1w update  ($(date '+%T')) ────"
    .venv/bin/python update_intraday_db.py --tf 1w --workers 8 || echo "  ⚠ 1w update failed"
    # the refresh writes only the last 35 days: a stock that split keeps its older weeks on the old price, and a stock new in the 1D database has
    # no weekly history at all. Both get their whole weekly history written again (2026-12-27; first run: 877 stocks, 2 min).
    .venv/bin/python -W ignore build_weekly_db.py --mend --workers 8 || echo "  ⚠ 1w mend failed"
  else
    echo "  (1w skipped — the week is not over; 1w runs after its last session or with FORCE_1W=1)"
  fi
  # 15m base delta top-up (source layer for derive_intraday full rebuilds; PK dedups).
  # LOCK-GUARD (2026-07-04): skip if a full derive_intraday is running — it holds a READ lock
  # on studio_15m_base.duckdb while this delta needs a WRITE lock → DuckDB conflict drops the
  # derive's in-flight tickers (612 lost once). Derive is one-off; skipping one nightly delta
  # is harmless (the base is only a source layer, re-topped the next night).
  echo "──── [2/2] 15m base delta  ($(date '+%T')) ────"
  if pgrep -f "derive_intraday.py --tf 15m" >/dev/null 2>&1; then
    echo "  ⏭  a 15m derive is active (holds the base read-lock) — skipping base delta this run"
  else
    .venv/bin/python build_15m_base.py --delta --days 4 --workers 6 || echo "  ⚠ 15m base delta failed"
    # 15m ENRICHED top-up (2026-07-09): the base above is only OHLCV; the enriched
    # studio_15m.duckdb (394 signal cols, served by Studio 15M) used to be a manual
    # one-off. Incremental mode appends ONLY bars newer than each ticker's last
    # enriched bar, computing signals over a 45-day warmup window — validated
    # bit-for-bit identical to a full re-derive, and runs in minutes not ~1.5h.
    echo "──── [2/2] 15m enriched top-up  ($(date '+%T')) ────"
    # nice + modest worker count: the 6-worker derive saturates every core; `nice`
    # keeps the live backend responsive if a user is active when this runs.
    nice -n 10 .venv/bin/python derive_intraday.py --tf 15m --all --incremental --workers 4 \
      || echo "  ⚠ 15m enriched top-up failed"
    # refresh the High-Base scanner's per-day MIN-15m-RSI cache from the new enriched bars
    .venv/bin/python build_m15_dayrsi.py 2>/dev/null || echo "  (m15_dayrsi rebuild skipped)"
    # ★ L-BAL + L-VX + OVD map + VOL7 (2026-09-06/07): the TradingView display scripts ported —
    # per-session 15m L-label balance (UDN / UDN+ / ★ marks) → data/lbal_signals.parquet, daily
    # L34/L46 graded V·VL·VH·VX → data/lvx_signals.parquet, OVD tokens OB/RC/CD/HO/NM? →
    # data/ovdmap_signals.parquet, 7-level volume regime (M·σ, jumps, VB2, SHIFT) →
    # data/vol7_signals.parquet; read by the Ultra chips, the chart lines and the Superchart rows.
    # READ-ONLY on studio_15m / studio_1h / studio_analytics (no lock conflict once the derive
    # above is done), full rebuild ~8 min, atomic replace so the live backend never sees a
    # half-written file. Descriptive only — never a ranking input. Non-fatal.
    #   ⚠️ 1H DEPENDENT (verified 2026-09-22): lbal_build ATTACHes studio_1h READ_ONLY for the
    #   L-VX 60m family counts. It reads as a 15m job and is not one. VOL7 inside it is daily-only
    #   and could in principle still be built — splitting the module is a separate change.
    if [ "$INTRADAY_TRUSTED" = "1" ]; then
      echo "──── ★ L-BAL / L-VX / OVD rebuild  ($(date '+%T')) ────"
      nice -n 10 .venv/bin/python lbal_build.py || echo "  ⚠ L-BAL rebuild failed"
    else
      echo "  ⏭  skipping ★ L-BAL / L-VX / OVD — lbal_build reads studio_1h"
      SKIPPED="$SKIPPED lbal"
      # VOL7 is daily-only: build it on its own so an untrusted 1H night does not freeze its row (2026-10-10)
      echo "──── VOL7 standalone (daily-only)  ($(date '+%T')) ────"
      nice -n 10 .venv/bin/python vol7_build.py || { echo "  ⚠ VOL7 standalone failed"; DEGRADED=1; }
    fi

    # 🔄 TURN% history store (TURN_PCT_V1, 2026-10-11) → data/turn_pct.parquet, read by sequence-search
    # line 10. 1D + 15m only (no 1H) so it runs regardless of the intraday trust gate. Read-only,
    # atomic replace, ~2 min. Superchart / Ultra compute the same number live through turn_pct.py.
    echo "──── 🔄 TURN% store  ($(date '+%T')) ────"
    nice -n 10 .venv/bin/python turn_pct_build.py || { echo "  ⚠ TURN% store failed"; DEGRADED=1; }

    # ⚖️ EVIDENCE history store (BOTTOM_EVIDENCE_V1, 2026-10-14) → data/evidence.parquet: the count of
    # agreeing validated axes per bar, same definition as the Superchart row (backend/evidence.py), so
    # the Ultra column reads an exact 3-bar count for the latest bar. Its ECHO axis reads
    # data/mtf_rev_signals.parquet, which mtf_rev_build.py refreshes from the 1H/4H stores — so that
    # runs first, only on a trusted intraday night. Read-only inputs, atomic replace, ~10 min
    # (the edge frame build dominates). Descriptive: identification + veto, never a direction.
    if [ "$INTRADAY_TRUSTED" = "1" ]; then
      echo "──── 🕰️ MTF-REV store  ($(date '+%T')) ────"
      nice -n 10 .venv/bin/python mtf_rev_build.py || echo "  ⚠ MTF-REV store failed (ECHO axis stays on the old store)"
    fi
    # DU/PU/PUP/PUU/DUU/DUP store (user's Pine, 2026-10-14) → data/pd_seq.parquet: the P/D EMA-cross
    # family with RSI + follow-through context, same pd_seq.compute as the Superchart; the Ultra rows
    # read the latest bar from it. 1D only, read-only, atomic replace, ~2 min. Display layer, unvalidated.
    echo "──── P/D sequence store  ($(date '+%T')) ────"
    nice -n 10 .venv/bin/python pd_seq_build.py || echo "  ⚠ P/D sequence store failed"
    # 🅡 RITA store (2026-10-25): the user's three Pine indicators (backend/rita.py) for every ticker and day →
    # data/rita_signals.parquet, read by the Ultra rows / filters / CSV and the RITA study. ~1 min, display layer.
    # ✂ reverse-split store (2026-12-01): Massive /v3/reference/splits → data/splits_reverse.parquet, read by RITA RS↓. Seconds.
    echo "──── ✂ reverse splits  ($(date '+%T')) ────"
    nice -n 10 .venv/bin/python splits_update.py || echo "  ⚠ splits update failed (RS↓ uses the previous list)"
    echo "──── 🅡 RITA store  ($(date '+%T')) ────"
    nice -n 10 .venv/bin/python rita_build.py || echo "  ⚠ RITA store failed (Ultra RITA filters show the previous day)"
    # F·P marks for the Ultra filters (2026-12-27): Focus 1-2-3-4 and Pullback P1-P3 of the last 10 days → data/step_row_latest.json, ~30 s
    nice -n 10 .venv/bin/python -W ignore step_row.py || echo "  ⚠ F·P marks failed (the Ultra F·P filters stay empty)"
    # BOX7 / DBOX7 (2026-12-27; here since 2026-12-29, it waited for the lake): data/week_box_list.json + week_box_latest.json for the Ultra filters,
    # reads only the daily bars, ~5 s
    nice -n 10 .venv/bin/python -W ignore week_box.py || echo "  ⚠ BOX7 marks failed (the Ultra BOX7 / DBOX7 filters show the previous day)"
    # 📈 E1 store (EARN_E123_V1, 2026-10-29): earnings reaction days from the research table + live SEC 8-K item 2.02
    # (EDGAR daily index → submissions, last 12 days) → data/e1_events.parquet for the Superchart E1 row. ~10 min (SEC rate).
    echo "──── 📈 E1 earnings store  ($(date '+%T')) ────"
    nice -n 10 .venv/bin/python earn_e1.py || echo "  ⚠ E1 store failed (E1 row shows the previous day)"
    # 🎯 defined targets for the Exact Sequence tab (2026-10-25): book exit vs control + ±3 ATR barrier per bar →
    # data/seq_outcomes.parquet. ~10 s.
    echo "──── 🎯 sequence targets  ($(date '+%T')) ────"
    nice -n 10 .venv/bin/python seq_outcome_labels.py || echo "  ⚠ sequence targets failed (Exact Sequence shows the previous day)"
    # ▽△ BOTTOM-ANATOMY first (moved here 2026-12-09): EVIDENCE's A axis reads data/anatomy_signals.parquet, and with the
    # rebuild further down every night's newest session went into ev_n WITHOUT its ▽△ reversals (256 tickers on 12-08).
    # Needs 1D + 1H (both updated above). Full comment at the MT5+ block below.
    if [ "$INTRADAY_TRUSTED" = "1" ]; then
      echo "──── ▽△ BOTTOM-ANATOMY rebuild  ($(date '+%T')) ────"
      nice -n 10 .venv/bin/python anatomy_build.py || echo "  ⚠ anatomy rebuild failed"
    else
      echo "  ⏭  skipping ▽△ BOTTOM-ANATOMY — anatomy_build reads studio_1h"
      SKIPPED="$SKIPPED anatomy"
    fi
    # ⚖️ EVIDENCE: incremental CONF since 2026-12-09 (data/evidence_conf_cache.parquet; --full rebuilds it) — see evidence_build.py
    echo "──── ⚖️ EVIDENCE store  ($(date '+%T')) ────"
    nice -n 10 .venv/bin/python evidence_build.py || { echo "  ⚠ EVIDENCE store failed"; DEGRADED=1; }
    # 🔭 big-move odds snapshot (2026-12-13, user "csv-shic iyos rom istoriac sheiqmnas"): today's 🔭 axes / chance for every ticker →
    # research_out/bigmove_odds_fwd/snap/<YYYY-MM>.parquet + MANIFEST.jsonl (point-in-time history, never recomputed). ~1 min. Display only.
    echo "──── 🔭 big-move odds snapshot  ($(date '+%T')) ────"
    nice -n 10 .venv/bin/python bigmove_odds.py snapshot || echo "  ⚠ 🔭 snapshot failed (history misses today)"
    # 🗓 weekly context (WEEKLY_CTX_V1, 2026-10-24): previous-week ⚖️W + weekly-bar Edge codes → data/weekly_ctx.parquet,
    # read by the Brain's gate_wk_evidence (×1.1) / gate_wk_repeat (×0.8). Needs the EVIDENCE store above. ~1.5 min.
    echo "──── 🗓 weekly context store  ($(date '+%T')) ────"
    nice -n 10 .venv/bin/python weekly_ctx_build.py || { echo "  ⚠ weekly context store failed (Brain weekly gates abstain)"; DEGRADED=1; }
    # 📈 Brain reality check (2026-10-24): backtest expectations under the Brain's OWN exit, the sealed drift detector
    # (research_out/brain_drift_v2, seal 723b0b928df4c88d — V1 3c7e793e3d92ba0c replaced revalidate's calendar-year rule) and the
    # execution audit (fill rate, unfilled-order shadow outcomes). Read-only for trading; reports only.
    echo "──── 📈 Brain expectations / drift / execution audit  ($(date '+%T')) ────"
    nice -n 15 .venv/bin/python -m brain.expectation build || echo "  ⚠ brain expectations failed"
    nice -n 15 .venv/bin/python -m brain.drift || echo "  ⚠ brain drift failed"
    nice -n 15 .venv/bin/python -m brain.execution_audit || echo "  ⚠ execution audit failed"
    # 🧭 STRUCTURAL_KNN_V1 forward log (sealed 8478fc6cb015d6c8, 2026-10-24): the frozen kNN/ridge model's predictions
    # for the session's Edge fires → data/knn_fwd/preds_<date>.parquet, written ONCE, read not before 2027-10-01.
    # Needs the EVIDENCE store above (ev_n). Builds the edge frame (~3 min). Research only, nothing reads it.
    echo "──── 🧭 kNN forward log  ($(date '+%T')) ────"
    nice -n 10 .venv/bin/python knn_fwd_log.py || echo "  ⚠ kNN forward log failed (that session stays unlogged)"
    # 🚀 pump analogs (2026-10-24): the session's pumps (≥+15 %, ≥$2, ≥$10M) + their 40 nearest historical analogs and
    # what those did next → data/pumps/latest.json, read by /api/pumps/latest and the Übersicht desktop widget. ~10 s.
    echo "──── 🚀 pump analogs  ($(date '+%T')) ────"
    nice -n 10 .venv/bin/python pump_analog.py || echo "  ⚠ pump analogs failed (widget shows the previous day)"
    # SEC insider quarterly archives for the sealed INSIDER_BUY forward read (2026-10-26): downloads a quarter once
    # SEC publishes it; one HEAD per missing quarter otherwise. Replaces the manual download step.
    echo "──── 🕴 SEC insider archives  ($(date '+%T')) ────"
    .venv/bin/python insider_sec_fetch.py || echo "  ⚠ SEC insider archive check failed (retried tomorrow)"
    # 📶 TC store (2026-10-22): Webull / Trading Central events, daily + weekly → data/tc_signals.parquet
    echo "──── 📶 TC store  ($(date '+%T')) ────"
    nice -n 10 .venv/bin/python tc_build.py || { echo "  ⚠ TC store failed (Superchart falls back to live compute)"; DEGRADED=1; }

    # ▽△ BOTTOM-ANATOMY history (2026-09-11): the per-session verdict + 0-8 score that /api/day1h
    # draws on the chart, for the whole universe and the whole history → data/anatomy_signals.parquet.
    # The endpoint computes it live one ticker at a time, so without this there is nothing to measure
    # the row against. 1D + 1H + 15m, read-only, ~4 min, atomic replace, non-fatal — hence INSIDE the
    # intraday branch, after the derive.
    #   MUST STAY IN PARITY WITH main.py::api_day1h — backend/tests/test_anatomy_parity.py. A moving
    #   threshold in `key` once put the 0-8 score at 54.7 % agreement with the chart and voided two
    #   sealed families. If that endpoint's definition changes, this file changes with it.
    #   DESCRIPTIVE ONLY: a DETECTOR (1.37x lift, 76 % recall, 33 % precision). Never a ranking input.
    #   ⚠️ 1H DEPENDENT (verified 2026-09-22): anatomy_build opens studio_1h for the 1H session
    #   shape (low_early, z_first/t_last, the late hi-vol T-reversal).
    #   (2026-12-09: the anatomy_build call itself now runs BEFORE the EVIDENCE store, above.)
    if [ "$INTRADAY_TRUSTED" = "1" ]; then
      # MT5+ (1D T5 echoed by 1H AND 15m T5 the same session) → data/mt5_signals.parquet, read by the Ultra
      # MT5+ chip. 2026-10-23 audit: it was never in the nightly, so the store stopped at 09-01 and the chip
      # could not fire on any newer bar. ~2 s. Search-exposed candidate, display only (mt5_build.py docstring).
      echo "──── MT5+ store  ($(date '+%T')) ────"
      nice -n 10 .venv/bin/python mt5_build.py || { echo "  ⚠ MT5 store failed"; DEGRADED=1; }
      # 🕐 H1B source (2026-10-23 audit): backend/onehour_capit.json — 1H VX-climax → R2X reclaim days. Its original
      # builder was never committed and the JSON was gone, so E_h1bottom / /api/h1-bottom-scan / the 🕐 badges were
      # dead. ~3 s, atomic replace. Read by edge_replay._load_h1 (per frame build) and the three scans.
      echo "──── 🕐 1H capit events  ($(date '+%T')) ────"
      nice -n 10 .venv/bin/python h1_capit_build.py || { echo "  ⚠ 1H capit events failed"; DEGRADED=1; }
    fi
  fi
else
  echo "  (intraday skipped — NO_INTRADAY=1)"
fi

# ── 🔁 EDGE frames re-warm AFTER the intraday stage (2026-10-23 stale-data audit) ─────────────────
# The 1D step (update_db.sh → /incremental-update → edge_replay.refresh_ob_days) rebuilds the backend's hot
# edge frames BEFORE the 1h / 15m DBs and m15_dayrsi receive the new session, and the intraday loaders were
# cached for the process lifetime — so 🕐DR, QZC, HB15, L43🔇, 🌀EAR, WSH🔎/💥 and the ⛔ dry-session veto
# never saw the newest bar. This drops the loader copies and rebuilds the frames (~3-5 min) in the running
# backend, and re-warms the 📐 MTF-EMA JSON on the fresh intraday data. Non-fatal.
echo "──── 🔁 EDGE frames re-warm after intraday  ($(date '+%T')) ────"
curl -sf -X POST --max-time 1500 "http://127.0.0.1:$PORT/api/studio/edge-refresh-intraday" \
  || { echo "  ⚠ edge re-warm failed (intraday flags on the newest bar stay missing until the next night)"; DEGRADED=1; }
echo

# (🗄️ 1m archive top-up + ⏱ 15m/1H/4H store moved down, before ↑↓ T/Z 4H·1H arrows — 2026-12-11, see there)

# ── 🔷 SHAPE × CONTEXT (2026-09-10) ───────────────────────────────────────────
# The TradingView "260910_SHAPE_CTX" script ported for display: the seven body-nest shapes under
# the Pine display priority (MTH > CL4 > MID > EXP > CON > LST > WRP), the ↑↓ arrow on the swallow
# shapes, the EFFORT grade 0-2, the 📍FLOOR / 🧱KEY / 🏆RS legs, the ⛔KNIFE veto and the two
# cluster axes 🎯 diversity / 🔁 density → data/shapectx_signals.parquet. Read by the Ultra chips,
# the Superchart SHAPE row and the Superchart CSV.
#   1D ONLY — reads studio_analytics `bars`, so it does NOT depend on the intraday derive above and
#   lives outside that branch. ~20 s, atomic replace, non-fatal.
#   DESCRIPTIVE ONLY: four sealed families (MOTHER_V1, SHAPE_CLUSTER_V1, SHAPE_GATE_V1,
#   SWALLOW_DIR_V1), k = 21, 0 BUILD — clustering measured monotonically WORSE, not better. The one
#   cell with two-window evidence is LST↑ and it is a VETO. Never a ranking input.
#   INDEPENDENT of the 1H/4H trust gate (verified 2026-09-22: no studio_1h / studio_4h reference).
echo "──── 🔷 SHAPE × CONTEXT rebuild  ($(date '+%T')) ────"
( cd "$ROOT/backend" && nice -n 10 .venv/bin/python shape_ctx_build.py ) || { echo "  ⚠ SHAPE_CTX rebuild failed"; DEGRADED=1; }

# ── ⚖️ PRICE × VOLUME MULTI (2026-09-22) ──────────────────────────────────────
# The TradingView "260921_PV_MULTI" script ported for display: the nine ordinal price×volume shapes
# (DIV UPP UPR REV RUP VUP TURN UP4 RE2) computed on BOTH price sources — close and ohlc4 — since
# the two disagree on 47% of hits → data/pv_multi_signals.parquet. Read by the Ultra chips and
# filters, the two Superchart PV rows and the Superchart CSV.
#   1D ONLY — reads studio_analytics `bars`, so it is INDEPENDENT of the 1H/4H trust gate and lives
#   outside that branch, beside SHAPE_CTX. ~10 s, atomic replace, non-fatal.
#   DESCRIPTIVE ONLY: PV_MULTI_V1 sealed k = 9 → 0 BUILD / 4 VETO_CANDIDATE / 5 NULL, every cell
#   negative in MINE. The four VETOes (REV RE2 UPP RUP) are RECORDED, NOT APPLIED. Never a ranking
#   input. Parity with the sealed research is pinned by tests/test_pv_multi_display_parity.py.
echo "──── ⚖️ PRICE × VOLUME rebuild  ($(date '+%T')) ────"
( cd "$ROOT/backend" && nice -n 10 .venv/bin/python pv_multi_build.py ) || { echo "  ⚠ PV_MULTI rebuild failed"; DEGRADED=1; }

# ── 📣 VOL ECHO (2026-09-27) ──────────────────────────────────────────────────
# The TradingView "260925_VOL_ECHO" script ported at its defaults: SPIKE · SPK · VE echo · Q quiet ·
# R after breakdown · ▲/▼ release · BO▲ BD▼ BOV▲ BDV▼ → data/vol_echo_signals.parquet. Read by the
# Ultra chips and filters, the Superchart ECHO row and the Superchart CSV.
#   1D ONLY — reads studio_analytics `bars`; INDEPENDENT of the 1H/4H trust gate. ~50 s, atomic
#   replace, non-fatal.
#   DESCRIPTIVE ONLY: every long study NULL; QR_REL_V1 veto (Q∧R then first ▲) CONFIRMED and
#   RECORDED, NOT APPLIED. Never a ranking input. Port pinned by tests/test_vol_echo_port.py.
echo "──── 📣 VOL ECHO rebuild  ($(date '+%T')) ────"
( cd "$ROOT/backend" && nice -n 10 .venv/bin/python vol_echo_build.py ) || { echo "  ⚠ VOL_ECHO rebuild failed"; DEGRADED=1; }

# ── ⟲ TURN·58 + ⟲ROW for Ultra (2026-09-28) ─────────────────────────────────────
# Last 15 sessions per ticker of the two Superchart turn-zone gauges (TURN·58 count, ⟲ROW per-row
# tiers) → data/turn_rowseq_signals.parquet, read by the Ultra filter chips. Runs AFTER the display
# stores above (it reads lbal/lvx/ovd/vol7/shape/pv/vol_echo + anatomy + studio_4h/1h + EDGE masks) and
# evaluates them with the Superchart's own JS (esbuild bundle of the catalog + lib/turnCount.js +
# lib/rowSeq.js). Atomic replace, non-fatal.
#   DESCRIPTIVE ONLY (TURN_SET_V1, ROWSEQ_V1): turn-zone identification, never a ranking input.
echo "──── ⟲ TURN·58 / ⟲ROW rebuild  ($(date '+%T')) ────"
( cd "$ROOT/backend" && nice -n 10 .venv/bin/python turn_rowseq_build.py ) || { echo "  ⚠ TURN/ROW rebuild failed"; DEGRADED=1; }

# ── 🧩 LS layer score (2026-10-23, user "kai") ─────────────────────────────────────
# One frozen LightGBM over physics + VOL7 + UDN★V + L-VX + OVD + T/Z/L scores the last 12 sessions
# → data/layer_score.parquet (ls, ls_base, per-date ls_pct), read by the Ultra 🧩LS column. Runs AFTER
# the volume stores it reads. Scoring only — the model is NEVER refit here (LAYER_SCORE_FWD_V1, read ≥ 2027-04-01).
echo "──── 🧩 LS layer score  ($(date '+%T')) ────"
( cd "$ROOT/backend" && nice -n 10 .venv/bin/python layer_score.py score ) || { echo "  ⚠ LS score failed"; DEGRADED=1; }

# ── V4 history increment (2026-10-05, user: "V4 mtlian DB bazashi" + "ki daamate gamis damatebebi") ──
# The Superchart V4 per bar (fired catalog keys) for every ticker → data/v4_signals.parquet, read by
# /api/studio/v4-marks (score re-summed with the CURRENT v4Weights.js). Recomputes the last 14 calendar
# days and merges them into the store, so a night skipped by the trust gate is healed by the next one.
# Same sources as TURN/ROW above (display stores + anatomy + EDGE frame) PLUS studio_4h/1h/15m for the
# REV / MTF-echo / turn-echo / mtf_conf fields → gated on the 1H/4H trust gate. ~5-10 min, atomic
# replace, non-fatal. DESCRIPTIVE ONLY: V4 as a ranker was measured NULL (research_out/V4_HISTORY_V1.md).
if [ "$INTRADAY_TRUSTED" = "1" ]; then
  echo "──── V4 history increment  ($(date '+%T')) ────"
  V4_SINCE=$(date -v-14d '+%Y-%m-%d')
  ( cd "$ROOT/backend" && nice -n 10 .venv/bin/python -W ignore v4_history_build.py --since "$V4_SINCE" --nightly ) \
    || { echo "  ⚠ V4 history increment failed"; DEGRADED=1; }
else
  echo "  ⏭  skipping V4 history increment — it reads studio_4h/1h/15m (next night heals the 14-day window)"
  SKIPPED="$SKIPPED v4hist"
fi

# ── 💠 GEX edge-context forward log (2026-07-22) ──────────────────────────────
# Options have NO historical snapshot, so GEX-confluence can only be validated by
# capturing the LIVE GEX context at each edge-fire day and joining forward returns
# months later. Runs at nightly (post-close) = EOD gamma levels. Non-fatal, isolated.
#   TIME-CRITICAL AND INDEPENDENT. There is no history API: a day missed here is gone forever, and
#   that is not hypothetical — 2026-07-27 was lost to a hang, and 2026-09-22 to an aborted run.
#   It must NEVER be gated on the 1H/4H writer (it reads neither), and its own failure is the one
#   independent failure that makes the whole night FAILED rather than merely DEGRADED.
echo "──── 💠 GEX edge-context log  ($(date '+%T')) ────"
if ( cd "$ROOT/backend" && .venv/bin/python gex_edge_logger.py ); then
  :
else
  echo "  ⛔ GEX log FAILED — today's options context cannot be recaptured (options plan off?)"
  FAILED=1
fi

# ── 💠 daily options snapshot, every liquid ticker (2026-10-09) ─────────────────────
# The edge log above only records tickers that fired an edge, so the Superchart ⚖️ VRP row was mostly
# empty. This snapshots every name with a $20M+ 20-day dollar volume (~2,000, ~12 min) whatever fired.
# Same no-history rule — a missed night is gone — but the edge log stays the primary, so a failure here
# marks the night DEGRADED, not FAILED.
echo "──── 💠 GEX daily snapshot, liquid names  ($(date '+%T')) ────"
if ( cd "$ROOT/backend" && set -o pipefail && .venv/bin/python gex_daily_logger.py | tail -8 ); then
  :
else
  echo "  ⚠ GEX daily snapshot failed (non-fatal; the edge log above is unaffected)"
  DEGRADED=1
fi

# ── [2/2] intraday + weekly DBs ────────────────────────────────────────────────
# NOTE (2026-07-24): evaluated deriving 1h/4h from the 15m base (single source) instead of the
# separate MASSIVE fetch below. Validation: OHLC came out bit-identical (1h & 4h, AAPL+NVDA,
# same 13:30/17:30 anchors) and derived 4h was even MORE complete — BUT 15m-summed VOLUME
# differs from MASSIVE's native intraday volume on a minority of bars (~9% on some 1h bars).
# Since the VSA/WLNBB/VABS signals are volume-classified, that would subtly shift them app-wide,
# so 1h/4h stay FETCHED (native volume authoritative). Revisit only if the volume source is
# ── 🔬 Analytics Center lake (2026-11-05, phase 1: docs/analytics_brain_architecture.html) ───────────────────────────
# lake bars (stitched + new sessions) → contract → current-year Superchart marks → contract → outcomes + maturity → contract,
# on the QUANT_RESEARCH SSD. Read-only on the app DB, ~5 min, one heavy step at a time; a failed gate keeps yesterday's lake.
# Non-fatal for the Brain: nothing in the Brain reads the lake yet.
if [ -d /Volumes/QUANT_RESEARCH/source_data ]; then
  echo "──── 🔬 Analytics lake (nightly)  ($(date '+%T')) ────"
  ( cd "$ROOT/backend" && nice -n 10 .venv/bin/python -m analytics.orchestrator run --nightly ) \
    || echo "  ⚠ analytics lake: a node or gate failed (see ~/…/analytics_lake/runs.jsonl); yesterday's lake stays"
  # ⭐ row of the Superchart (2026-12-26): the fire rows of the saved combinations for the new lake build → analytics_lake/fav_rows.npz.
  # ~2.5 min, ~3 GB here once, instead of on the first chart opened in the morning. Non-fatal (the first chart then computes them).
  ( cd "$ROOT/backend" && nice -n 15 .venv/bin/python -W ignore -m analytics.fav_row ) || echo "  ⚠ ⭐ fav rows not precomputed"
  # 📏 E200✓ list (2026-12-26): data/ema200_list.json, ~20 s. Non-fatal (the page computes it itself).
  ( cd "$ROOT/backend" && nice -n 15 .venv/bin/python -W ignore ema200_hold.py ) || echo "  ⚠ E200 list not precomputed"
  # 2026-12-26 (user "ki, sheavse aklebuli nishnebi"): the Superchart rows of 2021-25 days the app DB does not hold; rewritten after the stores so a day the
  # app has taken over since is not read twice. ~1 min, non-fatal (yesterday's files stay).
  ( cd "$ROOT/backend" && nice -n 15 .venv/bin/python hist_build/fill_app.py > /dev/null ) || echo "  ⚠ filled Superchart rows not refreshed"
  # ── 📦 zone P34 / P89 / TZL daily research store (2026-11-22, user "ki, daamate gamis ganaxlebashi") ──
  # research_features/zone_pcross/{daily,zones}.parquet rebuilt from the fresh lake bars + both studio DBs (READ_ONLY): P34 / P89 crosses,
  # TZL codes, zones_v2 fields, all causal (research_out/zone_pcross_store/README.md). ~70 s, peak RSS ~7-8 GB — runs AFTER the lake,
  # one heavy step at a time. Atomic replace, non-fatal (a failure keeps yesterday's store). Research store only; the app never reads it.
  echo "──── 📦 zone P34/P89/TZL store  ($(date '+%T')) ────"
  ( cd "$ROOT" && set -o pipefail && nice -n 15 backend/.venv/bin/python research_out/zone_pcross_store/build.py | tail -2 | cut -c1-200 ) \
    || echo "  ⚠ zone P34/P89/TZL store rebuild failed (yesterday's store stays)"
  # ↑/↓ T/Z arrows v2 (2026-12-02, per-code approved rules backend/tz_arrows_v2_rules.json; 19 codes: passed Z6↑ Z2G↑ Z9↑↓ T1↑ + exploratory ⚠️ sides, research_out/tz_arrows_v2/decisions.json): lake atoms + zone TZ codes → data/tz_arrows.parquet, read by the
  # Superchart T/Z rows. Needs both stores above; ~30 s. Non-fatal (yesterday's arrows stay). Forward test TZ_ARROWS_FWD_V1 reads the lake itself.
  echo "──── ↑↓ T/Z arrows store  ($(date '+%T')) ────"
  ( cd "$ROOT/backend" && nice -n 15 .venv/bin/python tz_arrows.py build | tail -1 ) \
    || echo "  ⚠ T/Z arrows store failed (yesterday's arrows stay)"
  # TZ W / TZ M rows (2026-12-02, user '9-ive gamoachine … calke xazi'): weekly / monthly T/Z codes + ⚠️ arrows (TZ_ARROWS_TF, none passed,
  # backend/tz_arrows_tf_rules.json) from the lake → data/tz_arrows_tf.parquet, stamped on the period's last trading day. ~20 s. Non-fatal.
  echo "──── ↑↓ T/Z W·M arrows store  ($(date '+%T')) ────"
  ( cd "$ROOT/backend" && nice -n 15 .venv/bin/python tz_arrows_tf.py build | tail -1 ) \
    || echo "  ⚠ T/Z W·M arrows store failed (yesterday's stays)"
  # MOVED HERE 2026-12-11 (user 'ki, gadaitane'): m1_daily_update stores TODAY only after 20:15 ET (post-market ends 20:00), else
  # yesterday. After the 12-09 speedups the step ran at 04:56 Tbilisi = 19:56 ET → 12-10 skipped, so 1m / bars_from_1m and the
  # TZ 4H·1H arrows lagged a day. Here (after the lake, ~06:15 Tbilisi = ~21:15 ET winter) it is past the cut-off; the script
  # also waits ≤ 30 min if it still starts between 16:00 and 20:15 ET. Nothing between the old and new place reads these stores.
  # ── 🗄️ research archives top-up (2026-10-29, user: "1m ukve gamis ganaxlebashi") ─────────────────────────────
  # grouped daily + 1-minute (intraday_1m/B prod tickers + ETFs, live C census names) through yesterday, on the research
  # SSD; split tickers are re-fetched whole (no basis seam). ~4 min, runs after the intraday writer so it never overlaps it.
  # Non-fatal: a failure only leaves the archive one night behind (the next run catches up from the last stored day).
  if [ -d /Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m ]; then
    echo "──── 🗄️ 1m + grouped-daily archive top-up  ($(date '+%T')) ────"
    ( cd "$ROOT/backend" && nice -n 10 .venv/bin/python m1_daily_update.py --threads 16 ) \
      || echo "  ⚠ archive top-up failed (1m / grouped daily stay one night behind)"
    # ── ⏱ 15m / 1H / 4H research bar store from the fresh 1m (2026-11-22, user "1 gaakete") ──
    # bars_from_1m/{15m,1h,4h}/<sym>.parquet (RTH bins + Wilder RSI14) so 2022+ intraday studies read bars in seconds instead
    # of rebuilding from 1m. Append-only: only days from the last cached day are rebuilt; a symbol whose older 1m history
    # changed (split re-fetch) or whose overlap day disagrees is rebuilt whole. Research store only — the app never reads it.
    # ~5-10 min, 4 workers, non-fatal (a failure leaves the store one night behind; the next run catches up).
    echo "──── ⏱ 15m/1H/4H bar store from 1m  ($(date '+%T')) ────"
    ( cd "$ROOT/backend" && set -o pipefail && nice -n 15 .venv/bin/python intraday_bars_cache.py --workers 4 | tail -4 ) \
      || echo "  ⚠ 15m/1H/4H bar store update failed (research store stays one night behind)"
    # ── 📊 session volume split (2026-12-22, user ✅): PM / RTH / AH volume per daily bar from the fresh 1m — the 1D volume includes
    # after-hours while the close does not, so the Superchart VOL chip gets "AH" / "AH90" (backend/session_volume.py). Current +
    # previous year files only (~3-4 min, 6 workers); research store on QUANT_RESEARCH + data/session_volume.parquet. Non-fatal.
    echo "──── 📊 session volume split  ($(date '+%T')) ────"
    ( cd "$ROOT/backend" && set -o pipefail && nice -n 15 .venv/bin/python session_volume.py build --workers 6 2>&1 | tail -1 ) \
      || echo "  ⚠ session volume split failed (yesterday's stays)"
  else
    echo "  (archive top-up skipped — QUANT_RESEARCH volume not mounted)"
  fi
  # TZ 4H / TZ 1H rows (2026-12-02, user 'ki, samive gaakete'): regular-session 4H / 1H T/Z arrows (TZ_ARROWS_INTRA, 1H Z6↑ passed, rest ⚠️,
  # backend/tz_arrows_intra_rules.json) from bars_from_1m (refreshed above) + previous-day lake atoms → data/tz_arrows_intra.parquet. ~70 s.
  echo "──── ↑↓ T/Z 4H·1H arrows store  ($(date '+%T')) ────"
  ( cd "$ROOT/backend" && nice -n 15 .venv/bin/python tz_arrows_intra.py build | tail -1 ) \
    || echo "  ⚠ T/Z 4H·1H arrows store failed (yesterday's stays)"
  # 🤫 ყუთი (2026-12-02, user 'chartze mianishnebad gamoachine'): quiet inside bars inside a box after a fall / near the high
  # (ZONE_DRYUP_V1 / REACC_DRYUP_V1 direction hint) → data/quiet_box.parquet since 2018. ~25 s. Non-fatal.
  echo "──── 🤫 quiet box store  ($(date '+%T')) ────"
  ( cd "$ROOT/backend" && nice -n 15 .venv/bin/python quiet_box.py build | tail -1 ) \
    || echo "  ⚠ quiet box store failed (yesterday's stays)"
  # ── 🏛 SEC events store (2026-12-11, user "ki, daiwye orive") ──
  # research_features/sec_events/: EDGAR daily form index since the last stored filing → per-CIK submissions JSON (free, ≤ 9 req/s,
  # User-Agent = SEC_USER_AGENT from backend/.env via sec_contact.py; without it the fetch is skipped) → filings / shares, then
  # daily.parquet = point-in-time SEC state per lake row (8-K items / 6-K on the session, shelf / S-1 / 424B / pending registration
  # ages, PIPE, deficiency, NT, reverse split, shares → mcap / rotation). Fetch ~1-3 min + daily rebuild ~1 min (peak RSS ~4.5 GB),
  # after the lake, atomic, non-fatal. Research store only — the app never reads it (research_out/sec_events_v1/README.md).
  echo "──── 🏛 SEC events store  ($(date '+%T')) ────"
  ( cd "$ROOT/backend" && set -o pipefail && nice -n 15 .venv/bin/python sec_events.py update 2>&1 | grep -e "update:" -e "daily written" -e "Error" | cut -c1-200 ) \
    || echo "  ⚠ SEC events store failed (yesterday's store stays)"
fi

# ── 🛤 PATH store (2026-12-09) ──────────────────────────────────────────────────────────────────────────────────────────
# The Superchart 🛤 PATH row's current state per ticker (LL → HL1 → HL2 leg quality, path open ≤ 120 bars after its HL) →
# data/swing_path.parquet, read by the Ultra 🛤 filters. Reads only the 1D Studio bars (~1-2 min). Non-fatal, display layer; the
# Superchart row computes live from the chart's own bars.
echo "──── 🛤 PATH store  ($(date '+%T')) ────"
( cd "$ROOT/backend" && set -o pipefail && nice -n 10 .venv/bin/python swing_path.py build 2>&1 | tail -1 ) \
  || echo "  ⚠ PATH store failed (Ultra 🛤 filters show the previous day)"

# ── 〽️ EW store (2026-12-11, user "gaakete orive") ─────────────────────────────────────────────────────────────────────────
# The Superchart 〽️ EW row's current state per ticker, 1D and 1W (automatic Elliott phase, likely next swing, invalidation) →
# data/elliott_state.parquet, read by the Ultra 〽️ column and filters. Reads the 1D + 1W Studio bars (~1-2 min). Non-fatal, display layer.
echo "──── 〽️ EW store  ($(date '+%T')) ────"
( cd "$ROOT/backend" && set -o pipefail && nice -n 10 .venv/bin/python elliott.py store 2>&1 | tail -1 ) \
  || echo "  ⚠ EW store failed (Ultra 〽️ filters show the previous day)"

# ── 🧩 STRUCT store (2026-12-06) ─────────────────────────────────────────────────────────────────────────────────────
# The Superchart 🧩 Struct marks (▭ base exit · △ triangle · ╲ sloped line; STRUCT v2 causal = TradingView '261206 Structure
# Confluence') for every ticker and day → data/struct_signals.parquet, read by the Superchart 🧩 STRUCT row and the Ultra 🧩 filters.
# Reads only the 1D Studio bars. Full ~15 min (8 workers); EXACT INCREMENTAL since 2026-12-10 (data/struct_cache: _base_at answers
# reused up to each ticker's first changed bar, 100-ticker fail-closed parity → full on any mismatch) ~3-4 min. Runs LAST;
# until it finishes the Superchart row computes live and the Ultra filters show yesterday. Non-fatal, display layer.
echo "──── 🧩 STRUCT store  ($(date '+%T')) ────"
( cd "$ROOT/backend" && set -o pipefail && nice -n 10 .venv/bin/python struct_signals.py build 8 2>&1 | grep -v "^  1[dw] [0-9]*/" | tail -6 ) \
  || echo "  ⚠ STRUCT store failed (Superchart computes live, Ultra 🧩 filters show the previous day)"

# ── 🗂 intraday DB re-order, WEEKLY on Saturday (2026-12-10, user "ki, 3 da 4 gaakete") ─────────────────────────────────
# update_intraday_db.py rewrites an overlap window IN PLACE every night, so each day lands in row groups that hold every
# ticker; one ticker had spread over 16 / 36 / 72 row groups of 4h / 1h / 15m and a Superchart switch read ~1 GB from them.
# studio/sort_intraday.py: copy → re-order by (ticker, date, universe) keeping the DDL / PRIMARY KEY / index, verified
# (rows, columns, constraints, sum(hash(row))) → live unchanged check → atomic replace. Non-fatal: a failure leaves the store as it was.
if [ "$(date +%u)" = "6" ]; then
  echo "──── 🗂 intraday re-order 4h·1h·15m (weekly)  ($(date '+%T')) ────"
  ( cd "$ROOT/backend" && set -o pipefail && taskpolicy -t2 -l2 nice -n 10 .venv/bin/python -m studio.sort_intraday 4h 1h 15m 2>&1 | tail -3 ) \
    || echo "  ⚠ intraday re-order failed (stores untouched)"
fi

# ── FINAL STATUS ──────────────────────────────────────────────────────────────────────────────
# One unambiguous word, because "DONE" next to a skipped critical branch is how 2026-09-22 read.
if [ "$FAILED" = "1" ]; then
  STATUS="FAILED"; CODE=1
elif [ "$DEGRADED" = "1" ]; then
  STATUS="DEGRADED"; CODE=3
else
  STATUS="PASS"; CODE=0
fi
echo "════════════════ $(date '+%F %T %Z') DONE — STATUS: $STATUS ════════════════"
[ -n "${FAIL_REASON:-}" ] && echo "   reason: $FAIL_REASON"
if [ "$INTRADAY_TRUSTED" != "1" ]; then
  echo "   1H/4H trust gate FAILED; skipped:${SKIPPED:- (none)}"
  echo "   The 1H/4H canonical and everything derived from it are LAST NIGHT'S. Independent"
  echo "   stages (15m chain, SHAPE_CTX, GEX) ran normally and are current."
fi
exit $CODE
