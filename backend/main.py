"""
main.py — FastAPI app + APScheduler + all API routes.
"""
from __future__ import annotations
import os
import sys
import logging
from typing import Optional

# ── Load .env before anything else reads os.environ ──────────────────────────
try:
    from dotenv import load_dotenv as _load_dotenv
    _env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    _load_dotenv(_env_path, override=False)   # override=False: real env vars take precedence
except ImportError:
    pass  # python-dotenv not installed — env vars must be set externally

# Ensure backend/ directory is on sys.path so sub-packages (analyzers/) are importable
# regardless of which directory uvicorn is launched from.
_backend_dir = os.path.dirname(os.path.abspath(__file__))
if _backend_dir not in sys.path:
    sys.path.insert(0, _backend_dir)

# ── Logging comes FIRST, before any optional-router guard ───────────────────────
# The two try/except blocks below that import studio_api and qlib_lab call log.warning()
# when the import fails. This block used to sit 35 lines AFTER them, so those handlers
# raised NameError and killed the process instead of degrading — the guard could not do
# the one thing it exists for. Moving it up also means the redaction filter is installed
# before the heavy imports run, so their log lines are covered too.
logging.basicConfig(level=logging.INFO)

# ── Secret-redaction filter (defense-in-depth) ──────────────────────────────────
# requests/urllib3 exceptions stringify the full request URL, which for Massive/
# Polygon calls carries `apiKey=<secret>`. A single root-logger filter guarantees
# NO log line (from any module, including 3rd-party) can ever emit the key, no
# matter how the message was formatted. Redacts apiKey / api_key / token / apitoken.
# 2026-10-24: moved to secrets_env.install_redaction() — scrubs at LogRecord creation, so handlers added later
# (uvicorn's) and formatted tracebacks are covered too; the nightly scripts use the same function.
from secrets_env import install_redaction as _install_redaction
_install_redaction()

log = logging.getLogger(__name__)

import concurrent.futures
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, BackgroundTasks, Query, Body, Request
from fastapi.responses import FileResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from data import fetch_ohlcv
from signal_engine import compute_signals
from wlnbb_engine import compute_wlnbb, score_last_bar, score_bars, l_signal_label
from predictor import predict_next
from l_sequence_predictor import predict_l_next
from stats_engine import compute_tz_l_matrix
from canonical_scoring_engine import compute_canonical_score, get_scoring_metadata, SCORING_ENGINE_NAME, SCORING_ENGINE_VERSION
from ultra_score import compute_ultra_score as _compute_ultra_score
from ultra_signal_parser import parse_stock_stat_signals as _parse_ultra_signals
from scanner import (
    run_scan, get_results, get_last_scan_time,
    get_scan_progress,
    save_watchlist, load_watchlist,
    save_settings, load_settings,
    run_combo_scan, get_combo_results, get_last_combo_scan_time,
    get_combo_scan_progress,
)
from combo_engine import compute_combo, last_n_active, COMBO_LABELS
from scan_cache import cached as _scan_cached   # single-flight TTL memo for DB-backed scans
from pump_finder import find_pump_combos, save_pump_combos, get_pump_combos
from paper_portfolio_migration import ensure_paper_portfolio_tables
from paper_portfolio_api import router as portfolio_router
from chart_obs_migration import ensure_chart_obs_tables
from chart_obs_api_v2 import router as chart_obs_router
from signal_replay_migration import ensure_signal_replay_tables
from signal_replay_routes import router as signal_replay_router
from ultra_pump_migration import ensure_ultra_pump_tables
from ultra_pump_routes import router as ultra_pump_router
from dashboard_routes import router as dashboard_router
from ultra_scan_migration import ensure_ultra_scan_tables
from ultra_scan_routes import router as ultra_scan_router
try:
    from studio_api import router as studio_router
    _STUDIO_AVAILABLE = True
except Exception as _studio_err:
    log.warning("Analytic Studio not available: %s", _studio_err)
    _STUDIO_AVAILABLE = False
try:
    from qlib_lab.api import router as qlib_router
    _QLIB_AVAILABLE = True
except Exception as _qlib_err:
    log.warning("QLIB lab not available: %s", _qlib_err)
    _QLIB_AVAILABLE = False

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger


@asynccontextmanager
async def lifespan(app: FastAPI):
    scheduler = None
    # Sync endpoints share anyio's worker pool (default 40). One page load fires ~200 requests, and a few
    # slow vendor calls used to pin all 40 → every endpoint (even /api/health) queued for minutes after a
    # restart. More tokens keep cheap endpoints flowing while slow VENDOR calls wait — but every extra
    # CPU-bound worker (bar_signals, scans) also competes for the GIL with the event loop, and at 120 a
    # page flood pushed /api/health past 40 s. 64 is the compromise (2026-10-22). (2026-10-21, user "ki")
    try:
        import anyio
        anyio.to_thread.current_default_thread_limiter().total_tokens = 64
    except Exception as _exc:
        log.warning("thread limiter not raised: %s", _exc)
    try:
        ensure_paper_portfolio_tables()
        ensure_chart_obs_tables()
        ensure_signal_replay_tables()
        ensure_ultra_pump_tables()
        ensure_ultra_scan_tables()
        # Studio schema DDL takes a one-time READ-WRITE connection; running it lazily on the
        # first /api/studio/stats call (post-restart page load) collided with concurrent
        # read-only readers → DuckDB "different configuration" errors on d+l1/h1 scans and
        # multi-second /studio/bars (black hover charts). Do the write window HERE, before
        # the server starts accepting requests. (2026-07-13)
        try:
            from studio.db import ensure_schema as _studio_ensure_schema
            _studio_ensure_schema()
        except Exception as _exc:
            log.warning("studio ensure_schema at startup failed (non-fatal): %s", _exc)
        # Pre-warm the EDGE FRAME in a BACKGROUND thread (2026-07-28). Everything that reads
        # edge_replay's frame — the EDGE column, ▽△ anatomy, the 📐 divergence rows — is
        # guarded to skip when the frame is cold, so that a chart request can never trigger a
        # multi-minute build on the request path. Correct, but it meant those fields stayed
        # EMPTY after every restart until someone happened to open the Edge board or Ultra.
        # Warming it here off-thread gives both: startup and chart loads stay fast, and the
        # frame is ready a minute or two later without anyone having to poke it.
        try:
            import threading as _th

            def _warm_edge_frame():
                try:
                    import time as _tt, edge_replay as _ER
                    _t0 = _tt.time()
                    _ER._frame(60, 3_000_000)
                    log.info("edge frame pre-warmed in %.0fs", _tt.time() - _t0)
                except Exception:
                    log.exception("edge frame pre-warm failed (non-fatal)")

            _th.Thread(target=_warm_edge_frame, name="warm-edge-frame", daemon=True).start()
        except Exception:
            log.exception("could not start edge-frame warm thread (non-fatal)")
        # Pre-warm memory cache from DB so dashboard/ultra tab show data immediately
        try:
            from ultra_orchestrator import load_latest_ultra_scan_from_db
            for _tf in ("1d", "4h"):
                for _uni in ("sp500", "nasdaq"):
                    try:
                        load_latest_ultra_scan_from_db(_uni, _tf)
                    except Exception:
                        pass
        except Exception as _exc:
            log.warning("DB pre-warm failed (non-fatal): %s", _exc)
        # ── Edge-frame warmup (2026-07-13): after a restart the first page load fired ~20 scans
        # that all cold-built edge_replay frames at once (now serialized by _FRAME_LOCK, but the
        # first visitor still waited minutes). Pre-build the two hot keys sequentially in a
        # daemon thread so the board hits warm frames.
        def _warm_edge_frames():
            import time as _t
            _t.sleep(3)                     # let the server bind/serve first
            import edge_replay as _ER
            for _key in ((60, 3_000_000), (60, 5_000_000)):
                try:
                    _ER._frame(*_key)
                    log.info("edge frame warmed %s", _key)
                except Exception as _e:
                    log.warning("edge frame warmup %s failed: %s", _key, _e)
            try:
                _ER.warm_scan_maps()        # 2026-12-30: the first Ultra scan after a restart took 113 s building these
            except Exception as _e:
                log.warning("scan map warmup failed: %s", _e)
            # ── GC freeze (2026-10-12): the warm frames (3M + 5M rows as per-ticker DataFrames), the 2.1M-entry
            # h1_quiet map and friends are ~1.3 GB of long-lived Python containers. Every full collection walked
            # all of them while holding the GIL, and during those walks every request stalled (/api/health took
            # 5-15+ s, Superchart 50-175 s; a process sample showed the main thread in set_traverse). Moving the
            # warm graph to the permanent generation takes it out of every later collection. Anything built
            # afterwards (rank_map, per-ticker edge maps) is still collected normally.
            try:
                import gc as _gc
                _gc.collect()
                _gc.freeze()
                log.info("gc.freeze after warm-up: %d objects frozen", _gc.get_freeze_count())
            except Exception:
                log.exception("gc.freeze skipped (non-fatal)")
        threading.Thread(target=_warm_edge_frames, daemon=True, name="edge-warmup").start()
        scheduler = BackgroundScheduler(timezone="America/New_York")
        def _scheduled_scan():
            if not get_scan_progress().get("running"):
                run_scan("1d")

        scheduler.add_job(
            _scheduled_scan,
            CronTrigger(hour="9,12,15", minute="30"),
            id="daily_scan",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )

        # ── Studio DB daily incremental refresh: market close + 1h, Mon-Fri ──
        # Market closes at 16:00 ET. We run at 17:00 ET to ensure all bars
        # are settled. Adds at most ~1 bar per ticker per day.
        def _scheduled_studio_refresh():
            try:
                from studio_api import _run_incremental
                _run_incremental(["sp500", "nasdaq", "index"])
            except Exception as _e:
                log.warning("Scheduled studio refresh failed: %s", _e)

        # DISABLED 2026-08-01. 17:00 ET is EXACTLY 01:00 Tbilisi in summer — this job
        # collided with the launchd nightly (com.sachoki.dbupdate) every single night,
        # and being first to fetch it stored PRELIMINARY aggregates: one hour after the
        # close, small-cap consolidated volume is not final (RGTI 07-31: stored
        # 15.56/1.7M vs the finalized 14.95/16.1M). The launchd delta then skipped those
        # rows as already-present, leaving 34% of nasdaq's day partial and 693
        # dual-universe tickers with two CONTRADICTORY bars — chart said T2G, matrix
        # said Z5. The launchd nightly owns the daily refresh; it runs later, on
        # finalized data, and covers russell2k too (this list never did).
        # scheduler.add_job(
        #     _scheduled_studio_refresh,
        #     CronTrigger(hour=17, minute=0, day_of_week="mon-fri"),
        #     id="studio_daily_refresh",
        #     replace_existing=True,
        #     max_instances=1,
        #     coalesce=True,
        # )

        # ── AI Journal daily cadence ────────────────────────────────────────
        # 15:30 ET: decide IN-SESSION (→ AT_DECISION fills, ~30 min before close).
        # 09:31 ET: fill yesterday's PENDING_OPEN at the open + grade + reflect.
        _AIJ_LLM = os.environ.get("AI_JOURNAL_LLM", "0") == "1"

        def _journal_session():
            try:
                from ai_journal.decide import run_session
                run_session()
            except Exception as _e:
                log.warning("Journal session failed: %s", _e)

        def _journal_open_routine():
            try:
                from ai_journal.fills import fill_pending_open
                from ai_journal.grading import grade_open_positions
                from ai_journal.lessons import reflect as _reflect
                fill_pending_open(); grade_open_positions()
                if _AIJ_LLM:
                    _reflect()
            except Exception as _e:
                log.warning("Journal open routine failed: %s", _e)

        # 2026-11-02 (user "да, отключи LLM-сессии AI Journal"): the AI Journal's Claude-API decision session and lesson
        # drafting duplicate the Brain's 📗 FULL book (Claude decides, with an audit + critic) and had failed every day on an
        # invalid ANTHROPIC_API_KEY (401). Off unless AI_JOURNAL_LLM=1. Fills + grading of open positions keep running;
        # Atomic / Capit journals and the SEC Form 4 insider feed (used by the Brain's FULL dossier) are untouched.
        if _AIJ_LLM:
            scheduler.add_job(_journal_session, CronTrigger(hour=15, minute=30, day_of_week="mon-fri"),
                              id="journal_session", replace_existing=True, max_instances=1, coalesce=True)
        # 9:50 (not 9:31): the Massive feed is ~15 min delayed, so today's opening
        # price isn't available right at the bell — fill once it is.
        scheduler.add_job(_journal_open_routine, CronTrigger(hour=9, minute=50, day_of_week="mon-fri"),
                          id="journal_open_routine", replace_existing=True, max_instances=1, coalesce=True)

        # Daily SEC Form 4 incremental — re-fetch the last few days (catches late /
        # amended filings) so the chart's ★ insider-buy markers stay fresh.
        def _insider_daily():
            try:
                from ai_journal.edgar import ingest_form4
                ingest_form4(days=5)   # small window, ~5 min, runs in-process
            except Exception as _e:
                log.warning("Insider daily ingest failed: %s", _e)

        scheduler.add_job(_insider_daily, CronTrigger(hour=18, minute=30, day_of_week="mon-fri"),
                          id="insider_daily", replace_existing=True, max_instances=1, coalesce=True)

        # ── Atomic + Capit PAPER journals: open today's picks, then grade matured ones ──
        # These two live in their own tables (atomic_position / capit_position) and were NEVER
        # scheduled — journal_open_routine above only grades the main journal_position. So they
        # froze in June 2026: atomic held 52 closed trades all from ONE week (36 of them from a
        # single day), capit had ZERO closed trades ever — its "51.7% win" was unrealised marks
        # on 58 still-open positions. A paper journal is the only TRUE out-of-sample evidence we
        # can get (a replay is in-sample by construction), but only if it actually accumulates.
        # 18:45 ET: after studio_daily_refresh (17:00, ~1h incl. the swap) so bars are current.
        def _paper_journals_daily():
            for name, mod in (("atomic", "ai_journal.atomic_journal"),
                              ("capit", "ai_journal.capit_journal")):
                try:
                    m = __import__(mod, fromlist=["open_from_scan", "grade"])
                    o = m.open_from_scan()          # dedupes against OPEN/PENDING holdings
                    g = m.grade()                   # fills PENDING + closes matured positions
                    log.info("paper journal %s: opened=%s pending=%s | graded=%s",
                             name, len(o.get("opened", [])), len(o.get("pending", [])), g)
                except Exception:
                    log.exception("paper journal %s failed (non-fatal)", name)

        scheduler.add_job(_paper_journals_daily, CronTrigger(hour=18, minute=45, day_of_week="mon-fri"),
                          id="paper_journals_daily", replace_existing=True, max_instances=1, coalesce=True)

        # Daily Zone-Edge ALERT — the OOS-validated retest+flip+volB pattern as a
        # daily log line (open the Zone Edge tab for the full clickable list).
        def _zone_setup_daily():
            try:
                from ai_journal.zone_events import live_setups
                r = live_setups(event_type="retest", slots={"vol": "B"},
                                require_flip=True, max_age_days=3)
                tks = [s["ticker"] for s in r.get("setups", [])][:25]
                log.info("ZONE-SETUP alert %s: %d confirmed retest+flip+volB: %s",
                         r.get("as_of"), r.get("confirmed", 0), ", ".join(tks))
            except Exception as _e:
                log.warning("Zone setup daily failed: %s", _e)

        scheduler.add_job(_zone_setup_daily, CronTrigger(hour=17, minute=30, day_of_week="mon-fri"),
                          id="zone_setup_daily", replace_existing=True, max_instances=1, coalesce=True)

        # Halts, news and mention counts (catalyst.py): every 5 min, the module decides which source is due
        def _catalyst_tick():
            try:
                from catalyst import tick
                tick()
            except Exception as _e:
                log.warning("catalyst tick failed: %s", _e)

        scheduler.add_job(_catalyst_tick, CronTrigger(minute="*/5"), id="catalyst", replace_existing=True, max_instances=1, coalesce=True)

        scheduler.start()
        log.info("Scheduler started (daily_scan @ 9:30,12:30,15:30 ET; "
                 "studio_daily_refresh @ 17:00 ET Mon-Fri; "
                 f"journal_session @ 15:30 {'ON' if _AIJ_LLM else 'OFF (AI_JOURNAL_LLM=0)'}; journal_open_routine @ 9:50 ET Mon-Fri; "
                 "insider_daily @ 18:30 ET Mon-Fri; zone_setup_daily @ 17:30 ET Mon-Fri; "
                 "paper_journals_daily @ 18:45 ET Mon-Fri)")
    except Exception as exc:
        log.warning("Scheduler failed to start: %s", exc)

    # ── Edge-frame PRE-BUILD (2026-10-21, user "ki") ─────────────────────────────────────────────
    # The warm (60 months, $3M dv) edge_replay frame is in-memory only, so after every restart the
    # FIRST Superchart/Edge page paid its multi-minute build while every other request queued behind
    # _FRAME_LOCK ("Backend unreachable", "loading…"). Build it once at startup in a daemon thread
    # instead; a page opened before it finishes still waits on the lock exactly as before, but a page
    # opened after a few minutes finds it warm. SACHOKI_NO_PREBUILD=1 skips it (dev / tests).
    if os.environ.get("SACHOKI_NO_PREBUILD") != "1":
        def _prebuild_edge_frame():
            import time as _t
            try:
                import edge_replay as _er
                t0 = _t.time()
                grp, as_of = _er._frame(60, 3_000_000)
                log.info("edge frame pre-built: %d tickers, as_of %s, %.0f s", len(grp), as_of, _t.time() - t0)
            except Exception as exc:
                log.warning("edge frame pre-build failed: %s", exc)
        threading.Thread(target=_prebuild_edge_frame, name="edge-frame-prebuild", daemon=True).start()

    yield

    if scheduler and scheduler.running:
        scheduler.shutdown(wait=False)


app = FastAPI(title="TZ Signal Dashboard", lifespan=lifespan)

# ── Local-API guard (security review 2026-12-19) ────────────────────────────────
# The API has no login. With CORS "*" any web page open in the browser could read
# every response and call every endpoint (files, Brain writes, paid LLM calls, heavy
# jobs). Now: CORS only for the Vite dev server; requests a browser marks as coming
# from another site are refused; a foreign Origin is refused; and when running on
# this Mac the Host must be localhost (blocks DNS rebinding). curl / scripts / the
# Übersicht widget send no Origin and no Sec-Fetch-Site, so they are unaffected.
_DEV_ORIGINS = ["http://localhost:5173", "http://127.0.0.1:5173"]
_LOCAL_HOSTS = {"127.0.0.1", "localhost", "[::1]", "::1"} | {
    h.strip() for h in os.environ.get("SACHOKI_ALLOWED_HOSTS", "").split(",") if h.strip()}
_ENFORCE_HOST = not os.environ.get("RAILWAY_ENVIRONMENT")

app.add_middleware(
    CORSMiddleware,
    allow_origins=_DEV_ORIGINS,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def _local_api_guard(request: Request, call_next):
    from fastapi.responses import JSONResponse
    from urllib.parse import urlsplit
    host_hdr = request.headers.get("host", "")
    host = urlsplit("//" + host_hdr).hostname or ""
    if _ENFORCE_HOST and host not in _LOCAL_HOSTS and f"[{host}]" not in _LOCAL_HOSTS:
        return JSONResponse({"detail": "host not allowed"}, status_code=403)
    if request.headers.get("sec-fetch-site", "") == "cross-site":
        return JSONResponse({"detail": "cross-site request refused"}, status_code=403)
    origin = request.headers.get("origin")
    if origin and origin != "null":
        o = urlsplit(origin)
        same = o.netloc == host_hdr
        if not same and origin not in _DEV_ORIGINS:
            return JSONResponse({"detail": "origin not allowed"}, status_code=403)
    elif origin == "null" and request.method not in ("GET", "HEAD", "OPTIONS"):
        return JSONResponse({"detail": "origin not allowed"}, status_code=403)
    resp = await call_next(request)
    # Error text from requests carries the full URL incl. apiKey=…; many endpoints return
    # str(exc). Scrub JSON bodies that contain a key-looking query param before they leave.
    if "application/json" in resp.headers.get("content-type", ""):
        body = b"".join([c async for c in resp.body_iterator])
        if _has_key_mark(body):
            from secrets_env import scrub as _scrub
            body = _scrub(body.decode("utf-8", "replace")).encode()
        from starlette.responses import Response as _Resp
        hdrs = {k: v for k, v in resp.headers.items() if k.lower() != "content-length"}
        return _Resp(content=body, status_code=resp.status_code, headers=hdrs,
                     media_type=resp.media_type, background=resp.background)
    return resp


import re as _re_guard
_KEY_MARK = _re_guard.compile(rb"(?i)(api[_-]?key|api[_-]?token|token)=")


def _has_key_mark(body: bytes) -> bool:
    """_KEY_MARK.search(body), 10x faster on large bodies: every match contains "key=" or "token=", so the regex runs only when
    one of them is there. On the 90 MB Ultra answer the regex alone froze the whole server for 1-2 s (2026-12-30)."""
    low = body.lower()
    return (b"key=" in low or b"token=" in low) and _KEY_MARK.search(body) is not None


app.include_router(portfolio_router)
app.include_router(chart_obs_router)
app.include_router(signal_replay_router)
app.include_router(ultra_pump_router)
app.include_router(dashboard_router)
app.include_router(ultra_scan_router)
if _STUDIO_AVAILABLE:
    app.include_router(studio_router)
if _QLIB_AVAILABLE:
    app.include_router(qlib_router)
try:
    # column breakdowns — descriptive counts over the shared primitive allowlist
    from studio_describe import build_router as _describe_router
    app.include_router(_describe_router())
except Exception as _e:                                              # noqa: BLE001
    print(f"studio describe surface unavailable: {_e}", flush=True)
try:
    # 🌍 FX pairs, metals (XAUUSD…) and crypto — grouped-daily table, display only
    from global_markets_api import build_router as _global_router
    app.include_router(_global_router())
except Exception as _e:                                              # noqa: BLE001
    print(f"global markets surface unavailable: {_e}", flush=True)
try:
    # 🗺 landscape overlay — volume-at-price mode and the void, per ticker, computed on the fly
    from landscape_api import build_router as _landscape_router
    app.include_router(_landscape_router())
except Exception as _e:                                              # noqa: BLE001
    print(f"landscape surface unavailable: {_e}", flush=True)
try:
    # 🙈 Blind Replay — the user's chart reading on hidden-future 2004-21 charts (decisions → data/blind_replay/)
    from blind_replay_api import build_router as _blind_replay_router
    app.include_router(_blind_replay_router())
except Exception as _e:                                              # noqa: BLE001
    print(f"blind replay surface unavailable: {_e}", flush=True)
try:
    # Edge Replay 2 — the same edge_replay computation (shared cache key) plus evidence
    # passports, deflation columns and a k counter. Labels, not a second engine.
    from edge_replay2_api import build_router as _replay2_router
    app.include_router(_replay2_router())
except Exception as _e:                                              # noqa: BLE001
    print(f"replay2 surface unavailable: {_e}", flush=True)
try:
    # the measurement console — expression in, matched-control measurement out, k charged.
    # The statistics run in a separate worker process (NakedStudy's clean room).
    from measure_api import build_router as _measure_router
    app.include_router(_measure_router())
except Exception as _e:                                              # noqa: BLE001
    print(f"measure surface unavailable: {_e}", flush=True)
try:
    # the forward day-counter. Its own router, so it cannot be shadowed by the session
    # routes' /{sid} catch-all — the same ordering trap that hid /parameters once already.
    from forward_status_api import build_router as _forward_status_router
    app.include_router(_forward_status_router())
except Exception as _e:                                              # noqa: BLE001
    print(f"forward status surface unavailable: {_e}", flush=True)
try:
    # Company Intelligence — the dependency graph. Reads are instant and harvests are
    # detached, so a first-time ticker never holds a request open for a document crawl.
    from company_graph_api import build_router as _company_graph_router
    app.include_router(_company_graph_router())
except Exception as _e:                                              # noqa: BLE001
    print(f"company intel surface unavailable: {_e}", flush=True)
try:
    from ai_journal.api import router as ai_journal_router
    app.include_router(ai_journal_router)
except Exception as _aij_exc:  # never block app startup on the journal
    log.warning("ai_journal router not loaded: %s", _aij_exc)
try:                                                    # ⚖️ VT panel + 📒 personal trade journal (user ✅ 2026-12-19)
    from vt_journal_api import router as _vt_journal_router
    app.include_router(_vt_journal_router)
except Exception as _vtj_exc:  # noqa: BLE001
    log.warning("vt/journal router not loaded: %s", _vtj_exc)
try:                                                    # 📐 price cone (CONE_CAL_V1 calibrated, user ✅ 2026-12-20)
    from cone_api import router as _cone_router
    app.include_router(_cone_router)
except Exception as _cone_exc:  # noqa: BLE001
    log.warning("cone router not loaded: %s", _cone_exc)

# Analytic Studio · semantics transport. Read-only, and deliberately arithmetic-free: the views
# it serves carry display_value as a STRING, so no component downstream ever receives an operand.
try:
    from studio_semantics_api import build_router as _studio_semantics_router
    app.include_router(_studio_semantics_router())
    from studio_session_api import build_router as _studio_session_router
    app.include_router(_studio_session_router())
except Exception as _sem_exc:  # a new surface must never block the existing app from starting
    log.warning("studio semantics router not loaded: %s", _sem_exc)


def _normalise_date(idx) -> list[str]:
    try:
        return list(idx.strftime("%Y-%m-%d"))
    except AttributeError:
        return [str(v)[:10] for v in idx]


def _df_to_records(df) -> list[dict]:
    dates = _normalise_date(df.index)
    df = df.copy()
    df.index = dates
    df.index.name = "date"
    records = df.reset_index()
    first = records.columns[0]
    if first != "date":
        records = records.rename(columns={first: "date"})
    records["date"] = records["date"].astype(str).str[:10]
    for col in ["sig_id", "bc", "zc"]:
        if col in records.columns:
            records[col] = records[col].astype(int)
    for col in ["is_bull", "is_bear"]:
        if col in records.columns:
            records[col] = records[col].astype(bool)
    bool_cols = [c for c in records.columns
                 if records[c].dtype == object and c not in ("date", "sig_name", "l_combo", "vol_bucket", "candle_dir")]
    for col in records.columns:
        if col in ("date", "sig_name", "l_combo", "vol_bucket", "candle_dir"):
            continue
        try:
            if str(records[col].dtype) == "bool":
                records[col] = records[col].astype(bool)
        except Exception:
            pass
    return records.to_dict(orient="records")


@app.get("/api/health")
def health():
    return {"status": "ok", "service": "tz-signal-dashboard", "version": "2.8"}


@app.get("/api/system/busy")
def api_system_busy():   # sync → threadpool; never on the event loop
    """⏳ what heavy work runs now — the bar on every page (user 2026-11-11). async + file/ps reads only, so it does not
    wait for a threadpool slot behind heavy sync handlers; in-process state (heavy lock, analytics jobs) added here."""
    import system_busy
    s = system_busy.status()
    try:
        from heavy_jobs import HEAVY
        s["heavy_lock"] = HEAVY.locked()
    except Exception:
        s["heavy_lock"] = None
    try:
        from analytics import jobs as _jobs
        s["jobs"] = [{"kind": j["kind"], "elapsed": j["elapsed"]} for j in _jobs.listing() if j.get("state") == "running"]
    except Exception:
        s["jobs"] = []
    s["busy"] = bool(s["busy"] or s["jobs"])
    return s


@app.get("/api/edge-audit")
def api_edge_audit():
    """2026-09-03 research audit of every displayed edge chip, read-only.

    Serves MASSIVE_DATA/APP_AUDIT/research_audit.json (producer: app_research_audit.py):
    per chip, the H=3/5/10/20/60 trade-level AND day-clustered stats plus a class
    (EVENT / DRIFT / NULL / MIXED, ·THIN when < 80 entry-days). Only 3 chips carry a
    convincing short-horizon event (🔄DR, 🥇G3, 🥇G3A); the rest are states whose edge
    accrues with holding time — selection criteria, not entry timing. Missing file → {}.
    """
    import json as _json, os as _os
    p = "/Users/sachoki/MASSIVE_DATA/APP_AUDIT/research_audit.json"
    try:
        d = _json.load(open(p))
    except Exception:
        return {"rows": {}, "as_of": None, "note": "audit file not found"}
    # Keyed by the mask column (E_*) as well as by chip label: labels get relabelled
    # (G3²RL → G3²RL🟡 by this very audit) while the column is the stable identity, so a
    # lookup by the CURRENT display label must still resolve.
    try:
        from edge_replay import DISPLAY_SETUPS as _DS
        _col2label = {c: l for l, c in _DS}
    except Exception:
        _col2label = {}
    rows, by_col = {}, {}
    for r in d.get("rows", []):
        if "skipped" in r:
            continue
        h = r.get("H", {})
        h5, h60 = h.get("5") or h.get(5) or {}, h.get("60") or h.get(60) or {}
        rec = {
            "class": r.get("class"), "col": r.get("col"),
            "audited_as": r["chip"],
            "h60": {k: h60.get(k) for k in ("n", "trade_med", "trade_win", "pos_years",
                                            "total_years", "n_days", "day_med", "day_win",
                                            "top2_share", "lpb")},
            "h5": {k: h5.get(k) for k in ("day_med", "day_win", "lpb")},
        }
        rows[r["chip"]] = rec
        by_col[r["col"]] = rec
        cur = _col2label.get(r["col"])
        if cur and cur != r["chip"]:
            rows[cur] = rec                     # current label → same record
    return {"as_of": d.get("as_of"), "run_id": d.get("run_id"),
            "horizons": d.get("horizons"), "rows": rows, "by_col": by_col}


@app.get("/api/gex/{ticker}")
def api_gex(ticker: str, max_dte: int = 60, expiration: str = None, source: str = "auto"):
    """💠 GEX levels (gamma-flip, power-zone, call/put walls, max-pain, net GEX, ATM IV)
    from the Massive options-chain snapshot (2026-07-22, ISOLATED options module).
    `expiration` (YYYY-MM-DD) targets one expiry like the OptionFlow dropdown; else
    aggregates ≤max_dte. Always returns available_expirations for the UI selector.
    Requires the Options plan; degrades to {available:false}. 15-min delayed. Cached."""
    exp = (expiration or "").strip() or None
    # source: 'massive' | 'cboe' | 'auto' (2026-08-03) — auto routes INDEX symbols to the
    # free Cboe CDN (SPX/NDX/RUT/VIX — Massive never carried index chains) and stocks to
    # Massive while it is still the primary during the parity week.
    _idx = {"SPX", "NDX", "RUT", "VIX", "XSP", "DJX"}
    src = source if source in ("massive", "cboe") else ("cboe" if ticker.upper().lstrip("_") in _idx else "massive")
    def _build():
        try:
            from gex_engine import gex_for_ticker
            r = gex_for_ticker(ticker, max_dte=int(max_dte), expiration=exp,
                               with_expirations=True, source=src)
            if not r or r.get("regime") is None:
                # no GEX but maybe expirations exist (populate the dropdown regardless)
                exps = (r or {}).get("available_expirations", [])
                return {"available": False, "ticker": ticker.upper(), "available_expirations": exps}
            r["available"] = True
            return r
        except Exception as e:
            log.debug("gex failed for %s", ticker, exc_info=True)
            return {"available": False, "ticker": ticker.upper(), "error": str(e)}
    try:
        return _scan_cached(f"gex:{ticker.upper()}:{max_dte}:{exp or 'agg'}:{src}", _build, ttl=600)
    except Exception as e:
        return {"available": False, "ticker": ticker.upper(), "error": str(e)}


@app.get("/api/gex-history/{ticker}")
def api_gex_history(ticker: str, days: int = 400):
    """Per-day GEX/VRP for one ticker, from the forward-accumulated log.

    The options provider sells a SNAPSHOT — there is no historical chain to buy, so this
    history cannot be backfilled and exists only because gex_edge_logger has been writing
    one row per edge-fire since 2026-07-22.

    WHICH MAKES IT SPARSE, AND SPARSE IN A PARTICULAR WAY
    A day is present when this ticker fired an edge that day, and absent otherwise. So a
    missing day means "nothing fired", not "the market was shut" and not "the fetch
    failed". That distinction has to survive the trip to the UI or the gaps get read as
    breakage, which is why `captured_days` and the log's own start date travel with the
    rows.

    Several edges can fire on one day and they share the ticker's GEX for that day, so
    rows are collapsed per date with the edge names kept.
    """
    import pandas as pd                                               # noqa: PLC0415
    from studio.paths import PROJECT_ROOT                             # noqa: PLC0415

    ticker = ticker.upper().strip()
    path = os.path.join(PROJECT_ROOT, "data", "gex_edge_log.parquet")
    # 2026-10-09: + gex_daily_log.parquet — every liquid ticker ($20M+ 20d dollar volume) every
    # session, whatever fired (gex_daily_logger.py). Merged per date; the edge log's rows keep
    # their edge names, daily-only rows carry edges=[].
    dpath = os.path.join(PROJECT_ROOT, "data", "gex_daily_log.parquet")
    if not os.path.exists(path) and not os.path.exists(dpath):
        return {"ticker": ticker, "available": False,
                "reason": "no gex_edge_log yet — nothing has been captured"}
    try:
        parts = [pd.read_parquet(x) for x in (path, dpath) if os.path.exists(x)]
        df = pd.concat(parts, ignore_index=True)
        df["date"] = df["date"].astype(str).str[:10]
        if "edge" not in df.columns:
            df["edge"] = None
        log_from, log_to = str(df["date"].min()), str(df["date"].max())
        total_days = int(df["date"].nunique())
        d = df[df["ticker"] == ticker]
        if not len(d):
            return {"ticker": ticker, "available": True, "rows": [], "captured_days": 0,
                    "log_from": log_from, "log_to": log_to, "log_days": total_days,
                    "note": "this ticker has never fired an edge while the log was running"}

        cols = ["vrp", "atm_iv", "rv_atr", "regime", "net_gex", "spot",
                "gamma_flip", "dist_flip", "power_zone", "call_wall", "put_wall",
                "max_pain", "total_oi"]
        cols = [c for c in cols if c in d.columns]
        rows = []
        for date, g in d.groupby("date"):
            first = g.iloc[0]
            row = {"date": str(date)[:10],
                   "edges": sorted({str(e) for e in g["edge"].dropna()})}
            for c in cols:
                v = first[c]
                row[c] = None if pd.isna(v) else (float(v) if hasattr(v, "item") and
                                                  not isinstance(v, str) else v)
            rows.append(row)
        rows.sort(key=lambda r: r["date"])
        return {"ticker": ticker, "available": True, "rows": rows[-days:],
                "captured_days": len(rows), "log_from": log_from, "log_to": log_to,
                "log_days": total_days,
                "note": "a day is present if this ticker fired an edge that day, or (from "
                        "2026-10-09) it was liquid enough ($20M+) for the daily snapshot"}
    except Exception as exc:                                          # noqa: BLE001
        log.warning("api_gex_history %s failed: %s", ticker, exc)
        return {"ticker": ticker, "available": False, "reason": str(exc)}


@app.get("/api/gex-batch")
def api_gex_batch(tickers: str, max_dte: int = 45, cap: int = 30):
    """Compact GEX regime for many tickers at once (Edge board / scanner badges).
    Concurrent + per-ticker TTL-cached; capped so a fresh batch stays bounded. Returns
    {ticker: {available, regime, atm_iv, spot, near} } where `near` = which level the
    price is hugging (put_wall/call_wall/power_zone/gamma_flip within 2%), else null."""
    from concurrent.futures import ThreadPoolExecutor
    tks = [t.strip().upper() for t in (tickers or "").split(",") if t.strip()][:int(cap)]

    def one(tk):
        try:
            from gex_engine import gex_for_ticker
            def _b(_tk=tk):
                r = gex_for_ticker(_tk, max_dte=int(max_dte))
                if r:
                    r["available"] = True
                    return r
                return {"available": False, "ticker": _tk}
            g = _scan_cached(f"gex:{tk}:{max_dte}", _b, ttl=600)   # same key+shape as /api/gex
            if not g or not g.get("available"):
                return tk, {"available": False}
            spot = g.get("spot")
            near = None
            if spot:
                for key in ("put_wall", "call_wall", "power_zone", "gamma_flip"):
                    lv = g.get(key)
                    if lv and abs(lv - spot) / spot <= 0.02:
                        near = key
                        break
            return tk, {"available": True, "regime": g.get("regime"),
                        "atm_iv": g.get("atm_iv"), "spot": spot, "near": near,
                        "lean": g.get("lean"), "lean_score": g.get("lean_score"),
                        "put_wall": g.get("put_wall"), "call_wall": g.get("call_wall"),
                        "max_pain": g.get("max_pain"),
                        # ⚖️ VRP (2026-07-26): IV vs ATR-realized vol dissonance
                        "rv_atr": g.get("rv_atr"), "vrp": g.get("vrp"),
                        "vrp_state": g.get("vrp_state")}
        except Exception:
            return tk, {"available": False}

    out = {}
    try:
        with ThreadPoolExecutor(max_workers=6) as ex:
            for tk, res in ex.map(one, tks):
                out[tk] = res
    except Exception as e:
        return {"gex": out, "error": str(e)}
    return {"gex": out}


@app.get("/api/zone-retest/tickers")
def zone_retest_tickers(lookback_min: int = 8, lookback_max: int = 90,
                        vol_min: float = 10.0, vol_max: float | None = None):
    """Tickers currently in a high-volume zone re-test, with vol band
    [vol_min, vol_max). Filter chips in Ultra call this per tier."""
    from ai_journal.zone_retest import active_retests
    try:
        res = active_retests(lb_min=lookback_min, lb_max=lookback_max,
                             vol_min=vol_min, vol_max=vol_max, limit=5000)
        return {"as_of": res["as_of"], "params": res["params"],
                "tickers": sorted({r["ticker"] for r in res["rows"]})}
    except Exception as e:
        log.warning("zone-retest tickers failed: %s", e)
        return {"as_of": None, "tickers": [], "error": str(e)}


@app.get("/api/zone-retest/zones/{ticker}")
def zone_retest_zones(ticker: str, lookback_min: int = 8, lookback_max: int = 90,
                      vol_min: float = 2.0, vol_max: float | None = None,
                      classify: bool = False):
    """All currently-active zones for one ticker (drawn on the chart) — default
    vol_min=2 shows every tier so chart matches whatever filter was used.

    If classify=true, each zone gets a `bar_classifications` array — every daily
    bar from trigger_date until today tagged inside / cross / touch_below /
    touch_above / above / below — used to render markers on the chart."""
    from ai_journal.zone_retest import zones_for_ticker, classify_recent_bars, get_analytics_conn
    tk = ticker.upper()
    try:
        zones = zones_for_ticker(tk, lb_min=lookback_min, lb_max=lookback_max,
                                 vol_min=vol_min, vol_max=vol_max)
        if classify and zones:
            # Need universe for the per-bar query
            with get_analytics_conn() as a:
                uni = a.execute(
                    "SELECT universe FROM bars WHERE ticker=? ORDER BY date DESC LIMIT 1",
                    [tk]).fetchone()
                as_of = str(a.execute("SELECT max(date) FROM bars").fetchone()[0])[:10]
            universe = uni[0] if uni else "sp500"
            for z in zones:
                z["bar_classifications"] = classify_recent_bars(
                    tk, universe, z["zone_low"], z["zone_high"],
                    since_date=z["trigger_date"], until_date=as_of)
        return {"ticker": tk, "zones": zones, "count": len(zones)}
    except Exception as e:
        log.warning("zone-retest zones failed for %s: %s", ticker, e)
        return {"ticker": tk, "zones": [], "error": str(e)}


@app.get("/api/spike-zones/scan")
def spike_zones_scan(lookback: int = 180, vol_x: float = 3.0, min_eps: int = 3, min_span: int = 40, tf: str = "1d"):
    """🔁 Spike-Zones — repeated volume spikes inside one price band, spread over months (watchlist filter)."""
    from ai_journal.spike_zones import scan
    from ai_journal.db import get_journal_conn
    try:
        res = scan(lookback=lookback, vol_x=vol_x, min_eps=min_eps, min_span=min_span, tf=tf)
        try:
            with get_journal_conn() as j:
                meta = {r[0]: (r[1], r[2]) for r in j.execute("SELECT ticker,name,sector FROM ticker_meta").fetchall()}
            for r in res["rows"]:
                r["name"], r["sector"] = meta.get(r["ticker"], ("", ""))
        except Exception:
            pass
        return res
    except Exception as e:
        log.warning("spike-zones scan failed: %s", e)
        return {"as_of": None, "rows": [], "error": str(e)}


@app.get("/api/focus-setup")
def focus_setup_scan():
    """🚩 "Focus on one setup" — stocks standing on step 1-4 at the last close, with the entry line and stop (watchlist, display only)."""
    from focus_setup import scan
    try:
        return scan()
    except Exception as e:
        log.warning("focus-setup scan failed: %s", e, exc_info=True)
        return {"as_of": None, "rows": [], "error": str(e)}


@app.get("/api/catalyst/all")
def catalyst_all():
    """Why it may be moving (halts, SEC filings, company news) + how much it is discussed, every ticker (catalyst.py, display only)."""
    from catalyst import everything
    try:
        return everything()
    except Exception as e:
        log.warning("catalyst failed: %s", e, exc_info=True)
        return {"rows": {}, "sectors": {"total": [0, None], "rows": []}, "times": {}, "error": "unavailable"}


@app.get("/api/catalyst/{ticker}")
def catalyst_one(ticker: str):
    from catalyst import one
    try:
        return one(ticker)
    except Exception as e:
        log.warning("catalyst %s failed: %s", ticker, e, exc_info=True)
        return {"ticker": ticker.upper(), "error": "unavailable"}


@app.get("/api/week-box")
def week_box_scan():
    """BOX7 — stocks whose weekly closes stand in a narrow zone for 7+ weeks, and the zones left in the last 4 weeks (watchlist, display only)."""
    from week_box import scan
    try:
        return scan()
    except Exception as e:
        log.warning("week-box scan failed: %s", e, exc_info=True)
        return {"as_of": None, "rows": [], "error": str(e)}


@app.get("/api/ema200-hold")
def ema200_hold_scan():
    """E200✓ / E200✗ — stocks whose return over (under) EMA200 was confirmed in the last 10 sessions and still holds (watchlist, display only)."""
    from ema200_hold import scan
    try:
        return scan()
    except Exception as e:
        log.warning("ema200-hold scan failed: %s", e, exc_info=True)
        return {"as_of": None, "rows": [], "error": str(e)}


@app.get("/api/spike-zones/zones/{ticker}")
def spike_zones_ticker(ticker: str, lookback: int = 180, vol_x: float = 3.0, min_eps: int = 3, min_span: int = 40,
                       tf: str = "1d"):
    from ai_journal.spike_zones import zones_for_ticker
    try:
        return zones_for_ticker(ticker, lookback=lookback, vol_x=vol_x, min_eps=min_eps, min_span=min_span, tf=tf)
    except Exception as e:
        log.warning("spike-zones zones failed for %s: %s", ticker, e)
        return {"ticker": ticker.upper(), "zones": [], "error": str(e)}


@app.get("/api/spike-zones/retest")
def spike_retest_scan(vol_x: float = 3.0, within: int = 10, recent: int = 5, zone: str = "range", tf: str = "1d"):
    """↩️ Spike-bar retest — spike, price leaves above the spike candle, comes back into it and closes above (watchlist)."""
    from ai_journal.spike_zones import retest_scan
    from ai_journal.db import get_journal_conn
    try:
        res = retest_scan(vol_x=vol_x, within=within, recent=recent, zone=zone, tf=tf)
        try:
            with get_journal_conn() as j:
                meta = {r[0]: (r[1], r[2]) for r in j.execute("SELECT ticker,name,sector FROM ticker_meta").fetchall()}
            for r in res["rows"]:
                r["name"], r["sector"] = meta.get(r["ticker"], ("", ""))
        except Exception:
            pass
        return res
    except Exception as e:
        log.warning("spike-retest scan failed: %s", e)
        return {"as_of": None, "rows": [], "error": str(e)}


@app.get("/api/spike-zones/retest/{ticker}")
def spike_retest_ticker(ticker: str, vol_x: float = 3.0, within: int = 10, recent: int = 250, zone: str = "range",
                        tf: str = "1d"):
    from ai_journal.spike_zones import retest_for_ticker
    try:
        return retest_for_ticker(ticker, vol_x=vol_x, within=within, recent=recent, zone=zone, tf=tf)
    except Exception as e:
        log.warning("spike-retest zones failed for %s: %s", ticker, e)
        return {"ticker": ticker.upper(), "zones": [], "error": str(e)}


@app.get("/api/triangles/scan")
def triangles_scan(tf: str = "1d", recent: int | None = None):
    """△ converging-trendline triangles / wedges — forming now or broken in the last `recent` bars (watchlist)."""
    from ai_journal.triangles import scan
    from ai_journal.db import get_journal_conn
    try:
        res = scan(tf=tf, recent=recent)
        try:
            with get_journal_conn() as j:
                meta = {r[0]: (r[1], r[2]) for r in j.execute("SELECT ticker,name,sector FROM ticker_meta").fetchall()}
            for r in res["rows"]:
                r["name"], r["sector"] = meta.get(r["ticker"], ("", ""))
        except Exception:
            pass
        return res
    except Exception as e:
        log.warning("triangles scan failed: %s", e)
        return {"as_of": None, "rows": [], "error": str(e)}


@app.get("/api/triangles/{ticker}")
def triangles_ticker(ticker: str, tf: str = "1d", lookback: int = 1000):
    """△ every non-overlapping triangle / wedge of the ticker's last `lookback` bars (chart overlay)."""
    from ai_journal.triangles import for_ticker
    try:
        return for_ticker(ticker, tf=tf, lookback=lookback)
    except Exception as e:
        log.warning("triangles failed for %s: %s", ticker, e)
        return {"ticker": ticker.upper(), "patterns": [], "error": str(e)}


@app.get("/api/bases/scan")
def bases_scan(tf: str = "1d", recent: int | None = None):
    """📦 long accumulation bases (narrowing / excursion-and-return) — alive now or left in the last `recent` bars (watchlist)."""
    from ai_journal.bases import scan
    from ai_journal.db import get_journal_conn
    try:
        res = scan(tf=tf, recent=recent)
        try:
            with get_journal_conn() as j:
                meta = {r[0]: (r[1], r[2]) for r in j.execute("SELECT ticker,name,sector FROM ticker_meta").fetchall()}
            for r in res["rows"]:
                r["name"], r["sector"] = meta.get(r["ticker"], ("", ""))
        except Exception:
            pass
        return res
    except Exception as e:
        log.warning("bases scan failed: %s", e)
        return {"as_of": None, "rows": [], "error": str(e)}


@app.get("/api/bases/{ticker}")
def bases_ticker(ticker: str, tf: str = "1d", lookback: int = 1000):
    """📦 every base of the ticker's last `lookback` bars with how it ended (chart overlay + history list)."""
    from ai_journal.bases import for_ticker
    try:
        return for_ticker(ticker, tf=tf, lookback=lookback)
    except Exception as e:
        log.warning("bases failed for %s: %s", ticker, e)
        return {"ticker": ticker.upper(), "bases": [], "error": str(e)}


@app.get("/api/structure/{ticker}")
def structure_ticker(ticker: str, tf: str = "1d", lookback: int = 1000, window: int = 3):
    """🧩 base box ▭ + △ triangle + ╲ sloped pivot trendline (LuxAlgo-style) on one chart, and one mark per bar listing which
    of them broke in the same direction within the last `window` bars (backend/ai_journal/structure.py). Reading layer only."""
    from ai_journal.structure import for_ticker
    try:
        return for_ticker(ticker, tf=tf, lookback=lookback, window=window)
    except Exception as e:
        log.warning("structure failed for %s: %s", ticker, e)
        return {"ticker": ticker.upper(), "boxes": [], "triangles": [], "tl": [], "marks": [], "error": str(e)}


@app.get("/api/furie/fit")
def furie_fit(c: str, ahead: int = 5, n: int = 32):
    """〰 FURIE chart curves for one segment of n = 12 | 32 | 64 | 128 | 192 bars: c = comma-separated closes (oldest → newest); backend/furie.py.
    192 (2026-11-09, user "192 mrudi chartze"): the scale whose end slope matches EMA34 best (research_out/furie_rotation_case/EMA_MAP.json)."""
    from furie import fit_segment
    try:
        return fit_segment([float(x) for x in c.split(",") if x.strip()], ahead=max(0, min(ahead, 20)), N=n if n in (12, 32, 64, 128, 192) else 32)
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/hv-zones/history/{ticker}")
def hv_zones_history(ticker: str, vol_min: float = 5.0,
                     from_date: str | None = None, limit: int = 500):
    """All historical HV-spike triggers for a ticker — chart 'history' overlay.
    from_date: optional, restricts to triggers since that date (matches the
    chart's earliest visible bar)."""
    from ai_journal.zone_retest import history_for_ticker
    try:
        return history_for_ticker(ticker, vol_min=vol_min,
                                  from_date=from_date, limit=limit)
    except Exception as e:
        log.warning("hv-zones history for %s failed: %s", ticker, e)
        return {"ticker": ticker.upper(), "zones": [], "error": str(e)}


@app.get("/api/gann-zones/history/{ticker}")
def gann_zones_history(ticker: str, pivot: int = 5,
                       from_date: str | None = None, limit: int = 500):
    """Pivot-based Gann historical zones (highs and lows of local swings)
    over the chart's visible range."""
    from ai_journal.gann_zones import history_pivots
    try:
        return history_pivots(ticker, pivot=pivot,
                              from_date=from_date, limit=limit)
    except Exception as e:
        log.warning("gann-zones history for %s failed: %s", ticker, e)
        return {"ticker": ticker.upper(), "zones": [], "error": str(e)}


@app.get("/api/gann-zones/tickers")
def gann_zones_tickers(lookback: int = 90, zone_kind: str = "any"):
    """Tickers whose current close sits inside a Gann zone (top, bottom, or
    either). Filter chip in Ultra calls this."""
    from ai_journal.gann_zones import active_tickers
    try:
        return active_tickers(lookback=lookback, zone_kind=zone_kind)
    except Exception as e:
        log.warning("gann zones tickers failed: %s", e)
        return {"tickers": [], "error": str(e)}


@app.get("/api/vol-class/history/{ticker}")
def vol_class_history(ticker: str, cls: str = "VB",
                      from_date: str | None = None, limit: int = 500,
                      peak: int = 0, supersede: int = 0):
    """All historical bars of a given volume-class (VB/W/...) for a ticker —
    chart overlay drawing S/R lines at each bar's [low, high]. `cls` is the
    TZ_WLNBB volume bucket (W/L/N/B/VB)."""
    from ai_journal.vol_class import history_vol_class
    try:
        return history_vol_class(ticker, cls=cls, from_date=from_date, limit=limit, peak=peak, supersede=supersede)
    except Exception as e:
        log.warning("vol-class history for %s (%s) failed: %s", ticker, cls, e)
        return {"ticker": ticker.upper(), "cls": cls, "zones": [], "error": str(e)}


@app.get("/api/vol-class/tickers")
def vol_class_tickers(cls: str = "VB"):
    """Tickers whose latest bar is volume-class `cls`. Ultra VB/W filter chip."""
    from ai_journal.vol_class import active_tickers
    try:
        return active_tickers(cls=cls)
    except Exception as e:
        log.warning("vol-class tickers (%s) failed: %s", cls, e)
        return {"cls": cls, "tickers": [], "error": str(e)}


@app.get("/api/gann-zones/zones/{ticker}")
def gann_zones_zones(ticker: str, lookback: int = 90):
    """Top + bottom Gann zones for one ticker with per-bar classifications."""
    from ai_journal.gann_zones import zones_for_ticker
    tk = ticker.upper()
    try:
        zones = zones_for_ticker(tk, lookback=lookback)
        return {"ticker": tk, "zones": zones, "count": len(zones)}
    except Exception as e:
        log.warning("gann zones for %s failed: %s", ticker, e)
        return {"ticker": tk, "zones": [], "error": str(e)}


@app.get("/api/gann-zones/scan")
def gann_zones_scan(lookback: int = 90):
    """Sidebar list view for the Gann-Zones page."""
    from ai_journal.gann_zones import scan as _gscan
    from ai_journal.db import get_journal_conn
    try:
        res = _gscan(lookback=lookback)
        with get_journal_conn() as j:
            meta = {r[0]: {"name": r[1], "sector": r[2], "mcap_bucket": r[3]}
                    for r in j.execute(
                        "SELECT ticker,name,sector,mcap_bucket FROM ticker_meta").fetchall()}
        for r in res["rows"]:
            m = meta.get(r["ticker"], {})
            r["name"]        = m.get("name") or ""
            r["sector"]      = m.get("sector") or ""
            r["mcap_bucket"] = m.get("mcap_bucket") or "unknown"
        return res
    except Exception as e:
        log.warning("gann zones scan failed: %s", e)
        return {"rows": [], "error": str(e)}


@app.get("/api/zone-retest/scan")
def zone_retest_scan():
    """List view for the HV-Zones page — all active tickers across all tiers
    with their meta + current zone + tier."""
    from ai_journal.zone_retest import scan
    from ai_journal.db import get_journal_conn
    try:
        res = scan()
        # Enrich with ticker_meta (sector/mcap/name)
        with get_journal_conn() as j:
            meta = {r[0]: {"name": r[1], "sector": r[2], "mcap_bucket": r[3]}
                    for r in j.execute(
                        "SELECT ticker,name,sector,mcap_bucket FROM ticker_meta").fetchall()}
        for r in res["rows"]:
            m = meta.get(r["ticker"], {})
            r["name"]        = m.get("name") or ""
            r["sector"]      = m.get("sector") or ""
            r["mcap_bucket"] = m.get("mcap_bucket") or "unknown"
        return res
    except Exception as e:
        log.warning("zone-retest scan failed: %s", e)
        return {"as_of": None, "rows": [], "error": str(e)}


@app.get("/api/zone-events/report")
def zone_events_report(vol_min: float = 5.0, lb_max: int = 90, horizon: int = 10,
                       first_only: bool = True, min_n: int = 30):
    """Zone EXIT vs RETEST forward-edge analytics + the bar-context lifts that
    most improve each event's outcome (research, whole-history)."""
    from ai_journal.zone_events import full_report
    try:
        return full_report(vol_min=vol_min, lb_max=lb_max, horizon=horizon,
                           first_only=first_only, min_n=min_n)
    except Exception as e:
        log.exception("zone-events report failed")
        return {"events": [], "context": {}, "error": str(e)}


@app.get("/api/fib/levels/{ticker}")
def fib_levels_api(ticker: str, mode: str = "macro", from_date: str | None = None,
                   years: int = 5):
    """Fibonacci retracement levels for a ticker — chart overlay. mode=macro
    (last `years`) or swing (visible range via from_date)."""
    from ai_journal.fib_levels import fib_levels
    try:
        return fib_levels(ticker, mode=mode, from_date=from_date, years=years)
    except Exception as e:
        log.warning("fib levels %s failed: %s", ticker, e)
        return {"ticker": ticker.upper(), "mode": mode, "levels": [], "error": str(e)}


@app.get("/api/zone-events/ticker/{ticker}")
def zone_events_ticker(ticker: str, vol_min: float = 5.0, from_date: str | None = None,
                       horizon: int = 10):
    """All EXIT/RETEST events for one ticker — chart overlay (zone + markers + flip)."""
    from ai_journal.zone_events import events_for_ticker
    try:
        return events_for_ticker(ticker, vol_min=vol_min, from_date=from_date, horizon=horizon)
    except Exception as e:
        log.warning("zone-events ticker %s failed: %s", ticker, e)
        return {"ticker": ticker.upper(), "events": [], "error": str(e)}


@app.get("/api/zone-events/examples")
def zone_events_examples(event_type: str = "retest", require_flip: bool = True,
                         vol_min: float = 5.0, horizon: int = 10, limit: int = 20):
    """~limit concrete example instances of a pattern (one per ticker) to open and
    inspect on the chart."""
    from ai_journal.zone_events import examples
    try:
        return examples(event_type=event_type, require_flip=require_flip,
                       vol_min=vol_min, horizon=horizon, limit=limit)
    except Exception as e:
        log.exception("zone-events examples failed")
        return {"examples": [], "error": str(e)}


@app.get("/api/zone-events/pattern")
def zone_events_pattern(event_type: str = "retest", require_flip: bool = False,
                        vol_min: float = 5.0, horizon: int = 10,
                        tz: str = "*", z: str = "*", flip: str = "*", l: str = "*", suffix: str = "*",
                        bodywk: str = "*", gaprng: str = "*", l5: str = "*", vol: str = "*"):
    """Full bar-code pattern → matched zone-event edge + example tickers. Each
    slot is a value or '*' (wildcard)."""
    from ai_journal.zone_events import pattern
    slots = {"tz": tz, "z": z, "flip": flip, "l": l, "suffix": suffix, "bodywk": bodywk,
             "gaprng": gaprng, "l5": l5, "vol": vol}
    try:
        return pattern(event_type=event_type, slots=slots, require_flip=require_flip,
                      vol_min=vol_min, horizon=horizon)
    except Exception as e:
        log.exception("zone-events pattern failed")
        return {"matched": {"n": 0}, "examples": [], "error": str(e)}


@app.get("/api/zone-events/live")
def zone_events_live(event_type: str = "retest", require_flip: bool = False,
                     vol_min: float = 5.0, horizon: int = 10, max_age_days: int = 5,
                     tz: str = "*", z: str = "*", flip: str = "*", l: str = "*", suffix: str = "*", bodywk: str = "*",
                     gaprng: str = "*", l5: str = "*", vol: str = "*", bools: str = "", cats: str = ""):
    """LIVE setup scan — recent bars matching the pattern, flagged confirmed
    (flip fired) vs pending (watch for flip). The OOS pattern as a daily alert.
    `bools` = comma-separated boolean signal names; `cats` = comma-separated
    col=val categoricals (flip_code, sequence p1_*/p2_*, fib_level, …)."""
    from ai_journal.zone_events import live_setups
    slots = {"tz": tz, "z": z, "flip": flip, "l": l, "suffix": suffix, "bodywk": bodywk,
             "gaprng": gaprng, "l5": l5, "vol": vol}
    bool_list = [b.strip() for b in bools.split(",") if b.strip()]
    cat_map = {}
    for pair in cats.split(","):
        if "=" in pair:
            k, v = pair.split("=", 1)
            cat_map[k.strip()] = v.strip()
    try:
        return live_setups(event_type=event_type, slots=slots, bools=bool_list, cats=cat_map,
                          require_flip=require_flip,
                          vol_min=vol_min, horizon=horizon, max_age_days=max_age_days)
    except Exception as e:
        log.exception("zone-events live failed")
        return {"setups": [], "count": 0, "error": str(e)}


@app.get("/api/zone-events/pattern/values")
def zone_events_pattern_values(event_type: str = "retest", require_flip: bool = False,
                               vol_min: float = 5.0, horizon: int = 10):
    """Distinct values per slot for the pattern builder dropdowns."""
    from ai_journal.zone_events import pattern_values
    try:
        return pattern_values(event_type=event_type, require_flip=require_flip,
                             vol_min=vol_min, horizon=horizon)
    except Exception as e:
        log.warning("pattern values failed: %s", e)
        return {"slots": {}, "error": str(e)}


@app.post("/api/admin/backfill-z1")
def admin_backfill_z1(universes: str = ""):
    """One-shot: backfill the historically-missing Z1 signal in `bars`
    (recompute with the fixed engine, patch only Z1-involved rows). Runs in a
    background thread; poll /api/admin/backfill-z1/status."""
    from studio.backfill_z1 import start_backfill_bg
    unis = [u.strip() for u in universes.split(",") if u.strip()] or None
    return start_backfill_bg(unis)


@app.get("/api/admin/backfill-z1/status")
def admin_backfill_z1_status():
    from studio.backfill_z1 import STATUS
    return STATUS


@app.get("/api/zone-events/sequences")
def zone_events_sequences(event_type: str = "exit_up", depth: int = 3, horizon: int = 10,
                          vol_min: float = 5.0, min_n: int = 30, ways: int = 2,
                          zone_def: str = "spike"):
    """AUTO-MINER: ranked multi-bar lead-in signal buildups before a zone exit.
    Each result is an ordered sequence (e.g. −2:sig_abs → −1:eb_bull → 0:vbo_up)
    with forward win-rate, lift and IS/OOS split. depth = bars back (2–4).
    zone_def: 'spike' (vol ≥ N×avg, V1) or 'vb' (VB vol-class bar, V2)."""
    from ai_journal.zone_events import exit_sequences
    try:
        return exit_sequences(event_type=event_type, depth=depth, horizon=horizon,
                             vol_min=vol_min, min_n=min_n, ways=ways, zone_def=zone_def)
    except Exception as e:
        log.exception("zone-events sequences failed")
        return {"event_type": event_type, "best": [], "worst": [], "error": str(e)}


@app.get("/api/zone-events/live-sequences")
def zone_events_live_sequences(event_type: str = "exit_down", zone_def: str = "spike",
                               depth: int = 4, max_age_days: int = 10, min_sigs: int = 2):
    """LIVE scan: recent zone exits with the de-biased lead-in buildup that fired,
    flagging any cross-stable validated pattern. No look-ahead (pivots excluded)."""
    from ai_journal.zone_events import live_sequences
    try:
        return live_sequences(event_type=event_type, zone_def=zone_def, depth=depth,
                             max_age_days=max_age_days, min_sigs=min_sigs)
    except Exception as e:
        log.exception("zone-events live-sequences failed")
        return {"event_type": event_type, "setups": [], "count": 0, "error": str(e)}


@app.get("/api/live-prices")
def live_prices(tickers: str):
    """Bulk LIVE price snapshot (Massive) for a comma-separated ticker list."""
    from data_polygon import fetch_snapshot
    tks = [t.strip().upper() for t in tickers.split(",") if t.strip()][:400]
    try:
        return {"prices": fetch_snapshot(tks)}
    except Exception as e:
        log.warning("live-prices failed: %s", e)
        return {"prices": {}, "error": str(e)}


@app.post("/api/journal/advise")
def journal_advise(items: list[dict]):
    """Generic advisory: judge a list of {ticker, setup?, source?} (BUY/WATCH/SKIP +
    conviction + thesis). Advisory — opens no positions. Used to decide ALL tickers
    on the Setups page (sequences + combos) at once."""
    from ai_journal.decide import advise_tickers
    try:
        return advise_tickers(items)
    except Exception as e:
        log.exception("advise failed")
        return {"decisions": [], "error": str(e)}


@app.post("/api/journal/advise-setups")
def journal_advise_setups(zone_def: str = "spike", max_age_days: int = 20, limit: int = 25):
    """Ask the journal's decision LLM to judge the Setups-Board tickers
    (BUY/WATCH/SKIP + conviction + thesis). Advisory — opens no positions."""
    from ai_journal.decide import advise_setups
    try:
        return advise_setups(zone_def=zone_def, max_age_days=max_age_days, limit=limit)
    except Exception as e:
        log.exception("advise-setups failed")
        return {"decisions": [], "error": str(e)}


@app.get("/api/market-breadth")
def api_market_breadth(refresh: bool = False):
    """Causal market-breadth regime (fraction of universe with +20d trailing return).
    The atomic capitulation-reversion edge trades in FEAR (risk_off), stands down in euphoria."""
    import market_breadth as mb
    try:
        data = mb.refresh_cache() if refresh else mb._load()
        cur = mb.current_regime(data)
        recent = list(data["series"].items())[-30:]
        return {**cur, "window": data.get("window"),
                "recent": [{"date": d, "breadth": v} for d, v in recent]}
    except Exception as e:
        log.exception("market breadth failed")
        return {"error": str(e)}


@app.get("/api/atomic-scan")
def api_atomic_scan(max_age_days: int = 4, dv_floor: float = 500_000, capit_window: int = 15):
    """Live 'weak-close gap-up' scan — bull T-signal + close=O + gap(G2/G3), the
    5-year-validated atomic edge. ≥$16 OR rescued by a B+ capit within `capit_window`
    days; 🔥post-capit confluence boosted and sorted to the top. Surfaces candidates only."""
    from ai_journal.atomic_scan import atomic_scan
    try:
        return _scan_cached(f"atomic:{max_age_days}:{dv_floor}:{capit_window}",
                            lambda: atomic_scan(max_age_days=max_age_days, dv_floor=dv_floor, capit_window=capit_window))
    except Exception as e:
        log.exception("atomic scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/p55-setup-scan")
def api_p55_setup_scan(max_age_days: int = 4, dv_floor: float = 500_000, window: int = 6):
    """Live scan for the validated P55 'refined grind' LONG setup (2026-06 research):
    1D+1H P55 exact + good-T (T5/T6/T9-12) + non-VB + Z1G/T5 prelude + P→D→P + shallow
    shakeout. Validated clip25 ~+1%, win ~50-54%, 5/6yr, median-positive. Candidates only."""
    from p55_setup_scan import p55_setup_scan
    try:
        return _scan_cached(f"p55:{max_age_days}:{dv_floor}:{window}",
                            lambda: p55_setup_scan(max_age_days=max_age_days, dv_floor=dv_floor, window=window))
    except Exception as e:
        log.exception("p55 setup scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/d-l1-scan")
def api_d_l1_scan(max_age_days: int = 4, dv_floor: float = 500_000):
    """Live scan for the validated D+L1 'bear-trap reversal' LONG setup (2026-06 research):
    a D-signal breakdown absorbed by an L1 VSA volume-line = failed breakdown → reversal.
    True path-sim (entry next-open, stop −12%, 20-bar): EXP +0.97%, win 51%, 5/6yr;
    +RSI<40 → +2.58%, win 58%, 6/6yr (only setup that survived 2022). Candidates only."""
    from d_l1_scan import d_l1_scan
    try:
        return _scan_cached(f"dl1:{max_age_days}:{dv_floor}",
                            lambda: d_l1_scan(max_age_days=max_age_days, dv_floor=dv_floor))
    except Exception as e:
        log.exception("d+l1 scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/engulf-scan")
def api_engulf_scan(max_age_days: int = 4, dv_floor: float = 500_000):
    """Live GEM2 — Engulf-Reversal (bull-T range-engulfs prior 2 bars, ≥$21, RSI<45, swallowed
    bar had L46/L5 VSA absorption). Backtest 'Engulf-L46' PF 2.94/6-of-6yr (era-tilted)."""
    from engulf_scan import engulf_scan
    try:
        return _scan_cached(f"engulf:{max_age_days}:{dv_floor}",
                            lambda: engulf_scan(max_age_days=max_age_days, dv_floor=dv_floor))
    except Exception as e:
        log.exception("engulf scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/t1-capbounce-scan")
def api_t1_capbounce_scan(max_age_days: int = 4, dv_floor: float = 500_000):
    """Live GEM1 — T1 capitulation-bounce (small T1 off a big-bear/capitulation Z, RSI30-50,
    vol=B). The most robust validated edge (6/6yr, TRAIN≈TEST era-independent, PF 2.32)."""
    from t1_capbounce_scan import t1_capbounce_scan
    try:
        return _scan_cached(f"t1cap:{max_age_days}:{dv_floor}",
                            lambda: t1_capbounce_scan(max_age_days=max_age_days, dv_floor=dv_floor))
    except Exception as e:
        log.exception("t1 capbounce scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/mtf-ema-scan")
def api_mtf_ema_scan(min_price: float = 3.0, min_avg_vol10: float = 30_000, refresh: bool = False):
    """Multi-TF EMA-stack signals (1412_SMX + 0912_RGTI Pine ports): 15m+1H+4H EMA geometry
    + Daily RSI/vol base, on completed session-anchored bars. 15-min JSON cache (the 3-DB
    tail pull is ~1-2 min); refresh=true forces a recompute."""
    from mtf_ema_scan import scan
    try:
        return scan(min_price=min_price, min_avg_vol10=min_avg_vol10,
                    use_cache_sec=0 if refresh else 900)
    except Exception as e:
        log.exception("mtf ema scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/t6-sc-scan")
def api_t6_sc_scan(max_age_days: int = 4, dv_floor: float = 500_000):
    """Live T6-SC-OVERSOLD — a T6 in the Wyckoff SC zone (±5% support) while RSI<40, non-VB.
    Validated 2026-07-04 (band+RSI plateau, 2×-slip-safe): +1.92/med+1.33/PF1.36/5-6yr/'22+0.28."""
    from t6_sc_scan import t6_sc_scan
    try:
        return _scan_cached(f"t6sc:{max_age_days}:{dv_floor}",
                            lambda: t6_sc_scan(max_age_days=max_age_days, dv_floor=dv_floor))
    except Exception as e:
        log.exception("t6-sc scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/sweep-scan")
def api_sweep_scan(max_age_days: int = 4, dv_floor: float = 500_000):
    """Live T1 LOW-SWEEP (SWEEP-only, GEM1 excluded) — a T1 that sweeps the t-2(+t-3) lows in the
    STATE band (≥$21, RSI30-50, vol=B). Modest standalone (+2.36, '22 +1.2); the weaker of the
    four T1/GEM1×sweep cells, tracked separately for refinement."""
    from sweep_scan import sweep_scan
    try:
        return _scan_cached(f"sweep:{max_age_days}:{dv_floor}",
                            lambda: sweep_scan(max_age_days=max_age_days, dv_floor=dv_floor))
    except Exception as e:
        log.exception("sweep scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/g3-gap-scan")
def api_g3_gap_scan(max_age_days: int = 4, dv_floor: float = 500_000):
    """Live scan for the validated G3 gap-reclaim LONG setup (2026-06 research):
    large gap-up (G3) on an oversold bar (RSI<45) + T-signal + L3 vol-line, non-VB.
    Validated (entry next-open, stop −12%, 20-bar): fwd20 +1.90%, win 58%. Candidates only."""
    from g3_gap_scan import g3_gap_scan
    try:
        return _scan_cached(f"g3:{max_age_days}:{dv_floor}",
                            lambda: g3_gap_scan(max_age_days=max_age_days, dv_floor=dv_floor))
    except Exception as e:
        log.exception("g3 gap scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/washout-reversal-scan")
def api_washout_reversal_scan(max_age_days: int = 5, dv_floor: float = 3_000_000):
    """Washout/capitulation reversal (2026-06-29): quality (beta 0.6–1.5) name oversold in a
    VIX-spike panic + RSI2-extreme + L12/L46 absorption, non-VB. CORE +1.73%/win57/6yr
    (2022-survivor); energy/semis booster +4.4%. First beta/regime-conditioned setup."""
    from washout_reversal_scan import washout_reversal_scan
    try:
        return _scan_cached(f"washout:{max_age_days}:{dv_floor}",
                            lambda: washout_reversal_scan(max_age_days=max_age_days, dv_floor=dv_floor))
    except Exception as e:
        log.exception("washout reversal scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/h1-bottom-scan")
def api_h1_bottom_scan(max_age_days: int = 6, dv_floor: float = 3_000_000):
    """1H-confirmed bottom (2026-06-29): a 1D deep-oversold name (RSI<35) whose 1H TF printed a
    VX-climax (RSI<30) → R2X reclaim. The 1H confirmation flips the 1D-oversold knife into an
    edge (−0.23%→+1.38%): RSI<35 +1.07%/6yr, RSI<30 +1.38%/6yr. Flag-free; caught MRNA/RKLB."""
    from h1_bottom_scan import h1_bottom_scan
    try:
        return _scan_cached(f"h1bottom:{max_age_days}:{dv_floor}",
                            lambda: h1_bottom_scan(max_age_days=max_age_days, dv_floor=dv_floor))
    except Exception as e:
        log.exception("h1 bottom scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/qz-capit-scan")
def api_qz_capit_scan(max_age_days: int = 6, dv_floor: float = 3_000_000):
    """🎯 QZ-Capit-Reversal (2026-07-11): quality-zone ($21-89) daily-Z oversold pullback (RSI<45)
    to a FRESH 15d-low whose intraday 1H shows a Z2G/Z1G capitulation + a T1G reversal confirm.
    +2.40/med+0.91/win52/PF1.41, 5-6yr era-independent (2022 flat). Born from an LLY chart obs,
    universe-dissolved, then RESCUED by price-bucketing (cheap-stock lottery was inflating it).
    Uses edge_replay's own E_qzcapit mask (no drift). Entry = next open."""
    def _build():
        import edge_replay as ER
        import pandas as pd
        grp, as_of = ER._frame(60, dv_floor)
        cut = pd.to_datetime(as_of) - pd.Timedelta(days=max_age_days)
        rows = []
        for tk, g in grp.items():
            if "E_qzcapit" not in g.columns:
                continue
            m = g[g["E_qzcapit"] & (pd.to_datetime(g["date"]) >= cut)]
            for _, r in m.iterrows():
                _rsi = float(r["rsi_14"])
                # every row satisfies fresh-low + 1H Z-cap + 1H-T1G by definition — so atoms
                # only carries what VARIES: deep-capitulation flag (RSI<35) and daily VSA L.
                _at = []
                if _rsi < 35:
                    _at.append("🔥deep")
                _at.append("1H·rev")   # 1H reversal-cluster confirmation (T1G/T5/T11/Z11/Z1G)
                # 🔑 key-level: support tested ≥2× = real level (QZ-Capit🔑 → 6/6yr, med+0.90);
                # weak level (untested) is a knife (med−0.42). See keylvl.py.
                if bool(r.get("key_level")):
                    _at.append("🔑key")
                elif r.get("key_touches") is not None:
                    _at.append("⚠️weak-sup")
                # 🏛️ BOS: structure shifted bullish (downtrend swing-high broken) ≤6d — confirms
                # the capitulation reversal (QZ-Capit+BOS → med+1.98/win55/6-6yr). See bos.py.
                if bool(r.get("bos_up")):
                    _at.append("🏛️BOS")
                # 🧱 order-block retest: price re-tapped an institutional absorption zone (last down
                # candle before a strong up-move) → QZ-Capit+OB med+4.46/win59/PF2.70/6-6yr. fvgob.py
                if bool(r.get("ob_retest")):
                    _at.append("🧱OB")
                _lsig = str(r.get("l") or "")
                if _lsig in ("L46", "L34"):
                    _at.append(_lsig)   # heavy-volume VSA on the daily bar
                rows.append({
                    "ticker": tk,
                    "signal_date": str(r["date"])[:10],
                    "date": str(r["date"])[:10],
                    "close": round(float(r["close"]), 2),
                    "price": round(float(r["close"]), 2),
                    "rsi": round(_rsi, 0),
                    "z_sig": str(r.get("z") or ""),
                    "l_sig": _lsig,
                    "universe": str(r.get("universe") or ""),
                    "tier": "premium" if _rsi < 35 else "",
                    "atoms": _at,
                    "fresh_low": bool(r.get("freshlow15", False)),
                })
            # 🎋 TLS-entry rows — the validated ENTRY refinement (2026-07-17, tls2.py): a QZ-Capit
            # fired ≤5 bars earlier and a Three Line Strike just completed on THIS bar (enter next
            # open). Distinct, LATER bar than the state row above, so surfaced separately: it is
            # the "enter now" moment. QZ-Capit🎋TLS +3.22/med+2.47/win55/PF1.57/5-6yr (base +2.04,
            # lift +1.18pp, TRAIN & TEST both positive, +2.98σ). This is the causal, tradeable one.
            if "E_qzcapit_tls" in g.columns:
                mt = g[g["E_qzcapit_tls"] & (pd.to_datetime(g["date"]) >= cut)]
                for _, r in mt.iterrows():
                    _rsi = float(r["rsi_14"])
                    _at = ["🎋TLS-entry"]
                    if bool(r.get("key_level")):
                        _at.append("🔑key")
                    if bool(r.get("bos_up")):
                        _at.append("🏛️BOS")
                    if bool(r.get("ob_retest")):
                        _at.append("🧱OB")
                    rows.append({
                        "ticker": tk,
                        "signal_date": str(r["date"])[:10],
                        "date": str(r["date"])[:10],
                        "close": round(float(r["close"]), 2),
                        "price": round(float(r["close"]), 2),
                        "rsi": round(_rsi, 0),
                        "z_sig": str(r.get("z") or ""),
                        "l_sig": str(r.get("l") or ""),
                        "universe": str(r.get("universe") or ""),
                        "tier": "premium",              # the entry signal ranks up
                        "atoms": _at,
                        "tls_entry": True,
                        "fresh_low": bool(r.get("freshlow15", False)),
                    })
        rows.sort(key=lambda x: (x["signal_date"], -x["rsi"]), reverse=True)
        return {"rows": rows, "count": len(rows), "as_of": str(as_of)[:10]}
    try:
        return _scan_cached(f"qzcapit:{max_age_days}:{dv_floor}", _build)
    except Exception as e:
        log.exception("qz capit scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/z-absorb-scan")
def api_z_absorb_scan(max_age_days: int = 6, dv_floor: float = 3_000_000):
    """💤 Z-Absorb-Turn (validated 2026-07-22): the PRIOR bar is a deep-bear Z5/Z11 carrying the
    wt_evr end-of-reaction + a RED L34 absorption (institutional soak into a no-result down bar);
    THIS bar confirms the turn with T3 or T9. Enter next open. n=142/6yr · ps +5.54 · med +2.51 ·
    win 58 · PF 2.44 · 5/6yr (2022 +9.4) · TRAIN+3.0 TEST+7.9. Ablation: the wt_evr+L34red anchor
    3× the bare Z5|Z11→T3/T9 (+1.83→+5.54); exit-invariant (5 exit families +); bootstrap 95%CI
    [+2.02,+9.32]; z=+2.69. 1D-native (cross-TF echo weak, like GEM1). Uses edge_replay's own
    E_zabsorb mask (no drift)."""
    def _build():
        import edge_replay as ER
        import pandas as pd
        grp, as_of = ER._frame(60, dv_floor)
        cut = pd.to_datetime(as_of) - pd.Timedelta(days=max_age_days)
        rows = []
        for tk, g in grp.items():
            if "E_zabsorb" not in g.columns:
                continue
            m = g[g["E_zabsorb"] & (pd.to_datetime(g["date"]) >= cut)]
            for _, r in m.iterrows():
                _rsi = float(r["rsi_14"])
                _t = str(r.get("t") or "")
                # every row is (prior Z5/Z11 + wt_evr + red-L34) → T3/T9 by definition; atoms carry
                # only what VARIES: which confirm bar, deep-oversold, quality-price, prior anchor.
                _at = [f"⤴{_t}"]                                   # T3 or T9 confirm
                if _rsi < 40:
                    _at.append("🔥deep")
                if 21 <= float(r["close"]) < 89:
                    _at.append("💎$21-89")                        # quality zone (+7.45 vs pooled)
                _pz = str(g["z"].shift(1).loc[r.name] if r.name in g.index else "")
                if _pz in ("Z5", "Z11"):
                    _at.append(f"⌛{_pz}")                         # the absorbing anchor
                rows.append({
                    "ticker": tk,
                    "signal_date": str(r["date"])[:10],
                    "date": str(r["date"])[:10],
                    "close": round(float(r["close"]), 2),
                    "price": round(float(r["close"]), 2),
                    "rsi": round(_rsi, 0),
                    "t_sig": _t,
                    "z_sig": str(r.get("z") or ""),
                    "l_sig": str(r.get("l") or ""),
                    "universe": str(r.get("universe") or ""),
                    "tier": "premium" if (21 <= float(r["close"]) < 89) else "",
                    "atoms": _at,
                })
        rows.sort(key=lambda x: (x["signal_date"], -x["rsi"]), reverse=True)
        return {"rows": rows, "count": len(rows), "as_of": str(as_of)[:10]}
    try:
        return _scan_cached(f"zabsorb:{max_age_days}:{dv_floor}", _build)
    except Exception as e:
        log.exception("z-absorb scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/l34cont-scan")
def api_l34cont_scan(max_age_days: int = 6, dv_floor: float = 3_000_000):
    """🏆 L34→L34 continuity (validated 2026-07-25, l34_validate.py): a T1 demand bar whose PRIOR
    bar was a Z-absorption, with the SAME L34 VSA volume-line printed on BOTH bars. The CONTINUITY
    is the edge — L34 on the T1 bar alone is null (+0.59/med−0.91/4-6yr); requiring it on the
    absorption AND the demand bar → mean +2.60/med +0.53/5-6yr with BOTH bear years positive
    (2021 +2.65, 2022 +2.52), worst −0.5, DSR 0.84. Not RSI-subsumed (beats an RSI<45 state on
    every axis; 2021 flips −2.4→+2.6). +🏆RS is the flagship: 5/5yr ALL-positive, worst +2.60,
    med +1.90, DSR 0.93. L46/L25 never persist across Z→T1 (n0) and L3→L3 fails — L34 specifically.
    Uses edge_replay's own E_l34cont mask (backtest == display, no drift)."""
    def _build():
        import edge_replay as ER
        import pandas as pd
        grp, as_of = ER._frame(60, dv_floor)
        cut = pd.to_datetime(as_of) - pd.Timedelta(days=max_age_days)
        rows = []
        for tk, g in grp.items():
            if "E_l34cont" not in g.columns:
                continue
            m = g[g["E_l34cont"] & (pd.to_datetime(g["date"]) >= cut)]
            _pz = g["z"].shift(1).fillna("")
            for _, r in m.iterrows():
                _rsi = float(r["rsi_14"])
                _px = float(r["close"])
                # every row is (prior Z + L34) → (T1 + L34) by definition; atoms carry only what
                # VARIES: the RS gate (the flagship), oversold depth, price zone, absorbing anchor.
                _at = []
                if bool(r.get("rs_intact", False)):
                    _at.append("🏆RS")                            # 5/5yr all-positive, worst +2.60
                if _rsi < 45:
                    _at.append("🔥deep")
                if 21 <= _px < 89:
                    _at.append("💎$21-89")                        # the bucket the edge was mined in
                _z = str(_pz.loc[r.name]) if r.name in _pz.index else ""
                if _z:
                    _at.append(f"⌛{_z}")                          # which Z absorbed
                rows.append({
                    "ticker": tk,
                    "signal_date": str(r["date"])[:10],
                    "date": str(r["date"])[:10],
                    "close": round(_px, 2),
                    "price": round(_px, 2),
                    "rsi": round(_rsi, 0),
                    "t_sig": str(r.get("t") or ""),
                    "z_sig": str(r.get("z") or ""),
                    "l_sig": str(r.get("l") or ""),
                    "universe": str(r.get("universe") or ""),
                    "tier": "premium" if bool(r.get("rs_intact", False)) else "",
                    "atoms": _at,
                })
        rows.sort(key=lambda x: (x["signal_date"], -x["rsi"]), reverse=True)
        return {"rows": rows, "count": len(rows), "as_of": str(as_of)[:10]}
    try:
        return _scan_cached(f"l34cont:{max_age_days}:{dv_floor}", _build)
    except Exception as e:
        log.exception("l34cont scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


# readable labels for the de-duplicated edge families (mirror edge_replay._FAMILIES)
_CONF_FAM_LABEL = {
    "capit": "capit", "retest": "retest", "spring": "spring", "gap": "gap",
    "atomic": "atomic", "oseq": "Z11T11", "l43": "L43", "engulf": "engulf",
}

# ── 🏆 Relative-Strength gate (validated 2026-07-13, rs_test.py / rs_sec.py) ──────────────
# rs = close/benchmark; INTACT = rs above its own EMA200. Sector-ETF version is the sharper
# gate (Cluster≥3: intact +4.49/med+3.29/win58/PF1.96 5-5yr incl 2022 vs broken +2.84/med+0.87
# 2021-22 negative); the sniper cell is "sector-RS intact while SPY-RS broken" = the strong
# name inside a beaten sector (med+4.12/win61/PF2.07). This is the CAG-vs-OKLO discriminator:
# CAG's RS collapsed all year (cluster fired & failed), OKLO's RS held (cluster paid).
_RS_S2E = {"Technology": "XLK", "Healthcare": "XLV", "Financials": "XLF", "Industrials": "XLI",
           "Materials": "XLB", "Consumer Discretionary": "XLY", "Consumer Staples": "XLP",
           "Energy": "XLE", "Utilities": "XLU", "Communication Services": "XLC",
           "Real Estate": "XLRE"}
_RS_CACHE: dict = {}


def _mtf_recovery_sets() -> tuple:
    """(k0_tickers, any_tickers) with an MTF-EMA recovery fire ≤5 days old — the 📐 booster axis
    (validated 2026-07-13, mtfcorr.py): edges firing with a recent multi-TF recovery geometry
    outperform — Cluster≥3 +3.64/med+1.83 vs +2.29/med+0.79; ⚡G3-Abs×K0 +7.49/med+4.39/win61/
    PF2.67 6-6yr (vs +3.47 without).

    Reads the mtf-ema JSON cache READ-ONLY — never triggers a rebuild. 2026-07-16 fix: this used
    to call api_mtf_ema_scan(), which rebuilds when its 15-min JSON cache is stale — a 1-2 min
    pull over the 15m/1h/4h DBs that can also hit 'database is locked' right after the nightly
    swap. That blocked the confluence + g3abs scans (45s+ timeouts, sections stuck 'scanning…').
    The 📐 badge is opportunistic: if the cache is missing/stale, skip it (the 📐 MTF-EMA board
    section warms it on its own)."""
    try:
        import json as _json, time as _t
        p = os.path.join(os.path.dirname(__file__), "mtf_ema_scan.json")
        # 2026-10-23: 6 h → 30 h. The JSON is warmed once a night (and again after the intraday stage), so a
        # 6 h limit blanked the 📐 badge every afternoon although the file was that night's.
        if not os.path.exists(p) or (_t.time() - os.stat(p).st_mtime) > 30 * 3600:
            return set(), set()          # missing or >30h stale → no badges, never block
        with open(p) as f:
            d = _json.load(f)
        rows = d.get("rows", []) if isinstance(d, dict) else []
        any_ = {r["ticker"] for r in rows if r.get("age_days", 99) <= 5}
        k0 = {r["ticker"] for r in rows if r.get("age_days", 99) <= 5 and "K0" in (r.get("variants") or [])}
        return k0, any_
    except Exception:
        return set(), set()


def _rs_sector_map() -> dict:
    import time as _t
    if "smap" not in _RS_CACHE or _t.time() - _RS_CACHE.get("smap_ts", 0) > 3600:   # 1 h (was process lifetime)
        _RS_CACHE["smap_ts"] = _t.time()
        try:
            import json as _json
            with open(os.path.join(os.path.dirname(__file__), "..", "data", "sector_map.json")) as f:
                _RS_CACHE["smap"] = _json.load(f)
        except Exception:
            _RS_CACHE["smap"] = {}
    return _RS_CACHE["smap"]


def _rs_bench_series() -> dict:
    """{etf: pd.Series(date_str -> close)} for SPY + 11 sector ETFs, ~6h TTL. Live fetch via
    Massive (data.fetch_ohlcv, 400 bars — enough for EMA200 min_periods=120); parquet fallback."""
    import time as _t
    if _RS_CACHE.get("bench") and _t.time() - _RS_CACHE.get("bench_ts", 0) < 6 * 3600:
        return _RS_CACHE["bench"]
    import pandas as _pd
    out = {}
    try:
        from data import fetch_ohlcv
        for et in ["SPY"] + sorted(set(_RS_S2E.values())):
            try:
                df = fetch_ohlcv(et, interval="1d", bars=400)
                d = df.reset_index()
                dcol = [c for c in d.columns if str(c).lower() in ("date", "datetime", "index", "timestamp")][0]
                out[et] = _pd.Series(d["close"].values,
                                     index=_pd.to_datetime(d[dcol]).dt.strftime("%Y-%m-%d"))
            except Exception:
                pass
    except Exception:
        pass
    if len(out) < 6:                       # live fetch failed — fall back to the saved parquet
        try:
            # 2026-10-23: through edge_replay._load_rs_ref, which tops the parquet up from the bars table —
            # the raw parquet lags 1-5 sessions, which left 🏆 RS False on the newest bars.
            from edge_replay import _load_rs_ref
            px, _ = _load_rs_ref()
            out = {c: px[c].dropna() for c in px.columns}
        except Exception:
            pass
    if out:
        _RS_CACHE["bench"] = out
        _RS_CACHE["bench_ts"] = _t.time()
    return out


def _rs_flags(g, ticker: str) -> tuple:
    """(sec_intact, spy_intact, has_data) — RS vs sector-ETF & SPY, EMA200 on the ratio."""
    try:
        import pandas as _pd, numpy as _np
        bench = _rs_bench_series()
        if "SPY" not in bench:
            return None, None, False
        et = _RS_S2E.get(_rs_sector_map().get(ticker, ""), None)
        tail = g.tail(340)
        ds = tail["date"].astype(str).str[:10]
        cl = tail["close"].to_numpy(float)
        def _intact(series):
            b = ds.map(series).to_numpy(float)
            with _np.errstate(invalid="ignore", divide="ignore"):
                rs = cl / b
            e = _pd.Series(rs).ewm(span=200, adjust=False, min_periods=120).mean().to_numpy()
            if _np.isnan(e[-1]) or _np.isnan(rs[-1]):
                return None
            return bool(rs[-1] > e[-1])
        spy_i = _intact(bench["SPY"])
        sec_i = _intact(bench[et]) if et and et in bench else None
        return sec_i, spy_i, (spy_i is not None)
    except Exception:
        return None, None, False


@app.get("/api/confluence-scan")
def api_confluence_scan(min_fam: int = 3, max_age_days: int = 6, dv_floor: float = 3_000_000):
    """🎯 Confluence / Cluster-Bottom (2026-07-12): the user's hypothesis — a real bottom is marked
    not by ONE edge but by SEVERAL distinct edge FAMILIES firing inside a tight 10-bar window. The
    forward edge rises MONOTONICALLY with the count and, unlike any single family, survives 2022 &
    cluster-dedup. $21-89, trail25, 6yr: ≥3 fam +3.05/med+1.60/win54 · ≥4 +4.66/med+3.12/win58/PF1.94.
    Gate $21+ (2026-07-13): $89+ bucket ladder validated separately (×3 med+2.42/win57, 2022-positive
    all tiers) — rows there carry a 💎$89+ atom. Uses edge_replay's own conf_n mask (no drift).
    Entry = next open. min_fam=3|4."""
    def _build():
        import edge_replay as ER
        import pandas as pd
        grp, as_of = ER._frame(60, dv_floor)
        cut = pd.to_datetime(as_of) - pd.Timedelta(days=max_age_days)
        fam_keys = list(_CONF_FAM_LABEL.keys())
        _mtf_k0, _mtf_any = _mtf_recovery_sets()
        rows = []
        for tk, g in grp.items():
            if "conf_n" not in g.columns:
                continue
            # gate $21+ (2026-07-13): the $89+ bucket ladder holds (×3 med+2.42/win57, all tiers
            # 2022-positive) — confluence bends the Fib price-zone law; <$21 lottery stays out.
            m = g[g["conf_anyfam"] & (g["conf_n"] >= min_fam) & (g["close"] >= 21)
                  & g["clean"] & (pd.to_datetime(g["date"]) >= cut)]
            for _, r in m.iterrows():
                _rsi = float(r["rsi_14"])
                _nfam = int(r["conf_n"])
                # which families lit up in the trailing 10-bar window (the "how many edges in the box")
                _fams = [_CONF_FAM_LABEL[f] for f in fam_keys if bool(r.get("cf_" + f, False))]
                # atoms carry only what VARIES: family count, the family names, deep-oversold flag
                _at = [f"×{_nfam}fam"] + _fams
                # 🏆 RS gate — read the frame's own per-bar flags (computed once in ER._prep;
                # recomputing here per row made the cold scan rebuild take 90s+). sec-lead =
                # strong name inside a beaten sector (med+4.12/win61/PF2.07).
                _sec_i = bool(r.get("rs_intact", False))
                _spy_i = bool(r.get("rs_spy_intact", False))
                if _sec_i:
                    _at.append("💪sec-lead" if not _spy_i else "🏆RS")
                if bool(r.get("E_g3abs")):
                    # ⚡ the "contradiction bar": G3 gap-up absorbed into a weak close on THIS bar
                    # (+4.52/med+2.68/PF1.93 inside a cluster — the AMD-Mar-2 archetype)
                    _at.append("⚡G3-Abs")
                if tk in _mtf_k0:
                    _at.append("📐K0")     # earliest multi-TF recovery geometry ≤5d — booster
                elif tk in _mtf_any:
                    _at.append("📐MTF")
                if bool(r.get("ob_retest")):
                    _at.append("🧱OB")     # order-block retest — Cluster+OB +2.16/PF1.92/6-6yr
                if float(r["close"]) >= 89:
                    _at.append("💎$89+")   # large-cap bucket — its own validated ladder
                if _rsi < 50:
                    _at.append("RSI<50")
                # LADDER tiers (episode analysis 2026-07-12, entry@≥3-birth, 4yr, n=12050):
                # ×3 +3.80/med+2.09/win55 · ×4 +4.72/win56 · ×5 +5.61/win59 · ×6+ +12.93/med+9.58/win72,
                # 27% of ×6+ end >+25%. BUT 60% of all big winners are ×3-only (they're 64% of episodes)
                # — so ×3 is the base, not noise; ×6+ is the rare sniper.
                _tier = "🔥×6+" if _nfam >= 6 else ("★×5" if _nfam == 5 else ("×4" if _nfam == 4 else "×3"))
                rows.append({
                    "ticker": tk,
                    "signal_date": str(r["date"])[:10],
                    "date": str(r["date"])[:10],
                    "close": round(float(r["close"]), 2),
                    "price": round(float(r["close"]), 2),
                    "rsi": round(_rsi, 0),
                    "z_sig": str(r.get("z") or ""),
                    "t_sig": str(r.get("t") or ""),
                    "l_sig": str(r.get("l") or ""),
                    "universe": str(r.get("universe") or ""),
                    "n_fam": _nfam,
                    "families": _fams,
                    "tier": _tier,
                    "atoms": _at,
                })
        # one row per ticker (the strongest cluster then freshest) — avoids duplicate keys and
        # matches the cluster-dedup philosophy (one bottom signal per name in the window)
        best = {}
        for r in rows:
            k = r["ticker"]
            if k not in best or (r["n_fam"], r["signal_date"]) > (best[k]["n_fam"], best[k]["signal_date"]):
                best[k] = r
        rows = list(best.values())
        # LADDER order: highest confluence first (×6+ → ×5 → ×4 → ×3), then freshest
        rows.sort(key=lambda x: (x["n_fam"], x["signal_date"], -x["rsi"]), reverse=True)
        return {"rows": rows, "count": len(rows), "as_of": str(as_of)[:10]}
    try:
        return _scan_cached(f"confluence:{min_fam}:{max_age_days}:{dv_floor}", _build)
    except Exception as e:
        log.exception("confluence scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/g3abs-scan")
def api_g3abs_scan(max_age_days: int = 6, dv_floor: float = 3_000_000):
    """⚡ G3-Abs 'contradiction bar' (2026-07-13): a G3 gap-up that closes WEAK (Atomic O-close)
    on the SAME bar — the gap got absorbed. +4.24/med+2.33/win56/PF1.83/5-6yr ($21+); inside a
    conf≥3 cluster +4.52/PF1.93; 🏆RS-intact tier +5.00/med+3.95/win60/PF2.08. Uses edge_replay's
    E_g3abs mask (no drift). Entry = next open."""
    def _build():
        import edge_replay as ER
        import pandas as pd
        grp, as_of = ER._frame(60, dv_floor)
        cut = pd.to_datetime(as_of) - pd.Timedelta(days=max_age_days)
        _mtf_k0, _mtf_any = _mtf_recovery_sets()
        rows = []
        for tk, g in grp.items():
            if "E_g3abs" not in g.columns:
                continue
            _gdates = pd.to_datetime(g["date"])
            m = g[g["E_g3abs"] & (_gdates >= cut)]
            # 🟡 TLS-watch: a Three Line Strike entry fired on this G3-Abs in the window. Tagged
            # WATCH, not built as an entry (2026-07-17, tls2.py): G3-Abs🎋TLS is +6.6/PF2.44 but
            # the lift over immediate entry is TEST-only (TRAIN 21-23 −0.55pp) → era-tilted, so we
            # only FLAG it, awaiting TRAIN confirmation — unlike QZ-Capit🎋TLS which is built live.
            _has_tls = bool(("E_g3abs_tls" in g.columns) and (g["E_g3abs_tls"] & (_gdates >= cut)).any())
            for _, r in m.iterrows():
                _rsi = float(r["rsi_14"])
                _sec_i = bool(r.get("rs_intact", False))
                _spy_i = bool(r.get("rs_spy_intact", False))
                _cn = int(r.get("conf_n", 0))
                # G3+O-close+bull-T+RSI<45+$21 are definitional — atoms carry only what VARIES
                _at = []
                if _has_tls:
                    _at.append("🟡TLS-watch")
                if _sec_i:
                    _at.append("💪sec-lead" if not _spy_i else "🏆RS")
                if tk in _mtf_k0:
                    _at.append("📐K0")     # K0×G3-Abs = +7.49/med+4.39/win61/PF2.67, 6-6yr
                elif tk in _mtf_any:
                    _at.append("📐MTF")
                if _cn >= 2:
                    _at.append(f"×{_cn}fam")   # firing inside a cluster (+4.52/PF1.93 at ≥3)
                if bool(r.get("mid_close", False)):
                    # 🕯️ the close sits in the MIDDLE of the bar's range (38-62%). Validated as an
                    # inverted-U gate 2026-07-27: med +1.96→+3.43, 5/6yr worst −0.8 → 6/6yr worst
                    # +1.5, DSR 1.000, plateau-wide. The only G3-Abs gate that is 6/6 with a
                    # positive worst year (🎋TLS 5/6 −1.9 · 🏆RS 4/5 −0.2) — and 3× the fires of RS.
                    _at.append("🕯️mid")
                if str(r.get("vb") or "") == "B":
                    _at.append("vol=B")
                _l = str(r.get("l") or "")
                if _l in ("L46", "L34", "L5"):
                    _at.append(_l)
                if float(r["close"]) >= 89:
                    _at.append("💎$89+")
                rows.append({
                    "ticker": tk,
                    "signal_date": str(r["date"])[:10],
                    "date": str(r["date"])[:10],
                    "close": round(float(r["close"]), 2),
                    "price": round(float(r["close"]), 2),
                    "rsi": round(_rsi, 0),
                    "t_sig": str(r.get("t") or ""),
                    "z_sig": str(r.get("z") or ""),
                    "l_sig": _l,
                    "universe": str(r.get("universe") or ""),
                    "n_fam": _cn,
                    "tier": "🏆RS" if _sec_i else "",   # auto tier-chip → RS filter for free
                    "atoms": _at,
                })
        # one row per ticker (freshest, RS-preferred), ordered RS-first then freshest
        best = {}
        for r in rows:
            k = r["ticker"]
            if k not in best or (r["tier"] != "", r["signal_date"]) > (best[k]["tier"] != "", best[k]["signal_date"]):
                best[k] = r
        rows = sorted(best.values(), key=lambda x: (x["tier"] != "", x["signal_date"], -x["rsi"]), reverse=True)
        return {"rows": rows, "count": len(rows), "as_of": str(as_of)[:10]}
    try:
        return _scan_cached(f"g3abs:{max_age_days}:{dv_floor}", _build)
    except Exception as e:
        log.exception("g3abs scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/l43-triple-scan")
def api_l43_triple_scan(max_age_days: int = 6, dv_floor: float = 5_000_000):
    """L43-TRIPLE (2026-06-30): L43 (VSA absorbed body) + reversal-T + gap-sweet, clean of
    suppressors, RSI<40, non-VB. 6-level validated (path-sim +2.13%/PF1.65/6yr, OOS-robust,
    Monte-Carlo P(>0)=100%, beats random by +1.62pp, ablation+plateau+broad). Premium=RSI<32/sector."""
    from l43_triple_scan import l43_triple_scan
    try:
        return _scan_cached(f"l43:{max_age_days}:{dv_floor}",
                            lambda: l43_triple_scan(max_age_days=max_age_days, dv_floor=dv_floor))
    except Exception as e:
        log.exception("l43 triple scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/seq-scan")
def api_seq_scan(max_age_days: int = 4, limit: int = 150, tf: str = "1d"):
    """Live scanner for the time-robust sequence rule-database (per-timeframe: 1d/4h/1h).
    Surfaces tickers whose trailing 2/3/4-bar TZ+L+ULTRA token sequence matches a ROBUST rule
    (STABLE, ≥5/6yr, not 2025-concentrated). med20/win are the rule's historicals."""
    from seq_scan import seq_scan
    try:
        _tf = tf if tf in ("1d", "4h", "1h") else "1d"
        return _scan_cached(f"seq:{max_age_days}:{limit}:{_tf}",
                            lambda: seq_scan(max_age_days=max_age_days, limit=limit, tf=_tf))
    except Exception as e:
        log.exception("seq scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/seq-scan-live")
def api_seq_scan_live(limit: int = 60):
    """TODAY-0 LIVE: tickers whose last completed bars match a robust-rule prefix where
    today's still-forming bar (current live price → engine signals) completes the sequence.
    Provisional (updates as price moves). Falls back when the session is closed."""
    from seq_scan import seq_scan_live
    try:
        return seq_scan_live(limit=limit)
    except Exception as e:
        log.exception("seq scan live failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/elliott/{ticker}")
def api_elliott(ticker: str, limit: int = 700, tf: str = "1d", k: float = 2.0):
    """〽️ EW chart overlay (2026-12-11): today's automatic Elliott count on the 1D 2×ATR zigzag — pivots with HH / HL / LH / LL,
    wave numbers of the current count, Fibonacci zones, the invalidation price and the likely next swing. Description only."""
    from elliott import chart
    try:
        _tf = tf if tf in ("1d", "1w") else "1d"
        _k = float(k) if float(k) in (0.0, 2.0, 3.0, 5.0) else 2.0   # 0 = AUTO (2026-12-12, v2 counting)
        return _scan_cached(f"elliott:{ticker.upper()}:{_tf}:{_k:g}:{limit}", lambda: chart(ticker, limit=limit, tf=_tf, k=_k), ttl=900)
    except Exception as e:
        log.exception("elliott failed")
        return {"ticker": ticker, "pivots": [], "count": None, "error": str(e)}


@app.get("/api/trendlines/{ticker}")
def api_trendlines(ticker: str, tf: str = "1d", limit: int = 700):
    """Auto pivot-based trendlines + sloped zones for the chart overlay (percent-tolerance,
    relevance-filtered, top-4 per side). headline = state vs best descending resistance."""
    from trendlines import detect
    try:
        _tf = tf if tf in ("1d", "1w") else "1d"
        return _scan_cached(f"tlines:{ticker.upper()}:{_tf}:{limit}",
                            lambda: detect(ticker, tf=_tf, limit=limit), ttl=1800)
    except Exception as e:
        log.exception("trendlines failed")
        return {"ticker": ticker, "tf": tf, "lines": [], "headline": None, "error": str(e)}


@app.get("/api/zone-retest-scan")
def api_zone_retest_scan(max_age_days: int = 4, dv_floor: float = 3_000_000):
    """🔁 Zone-Retest live scanner — buy the 2nd+ touch (retest) of a support zone, not the
    first drop. Mirrors edge_replay E_zoneretest. 🔥absorb tier + ⚡/⛔ badges."""
    from zone_retest_scan import zone_retest_scan
    try:
        return _scan_cached(f"zoneretest:{max_age_days}:{dv_floor}",
                            lambda: zone_retest_scan(max_age_days=max_age_days, dv_floor=dv_floor))
    except Exception as e:
        log.exception("zone retest scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/engulf-goga-scan")
def api_engulf_goga_scan(max_age_days: int = 4, dv_floor: float = 3_000_000, min_net: int = 3):
    """🥊 Engulf-Goga accumulation DESCRIPTOR (not a validated edge — net failed random-control
    7×). Green bars absorbing the prior distribution (net = swallowed-red − swallowed-green ≥ min_net)."""
    from engulf_goga_scan import engulf_goga_scan
    try:
        return _scan_cached(f"goga:{max_age_days}:{dv_floor}:{min_net}",
                            lambda: engulf_goga_scan(max_age_days=max_age_days, dv_floor=dv_floor, min_net=min_net))
    except Exception as e:
        log.exception("engulf goga scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/highbase-scan")
def api_highbase_scan(max_age_days: int = 4, dv_floor: float = 3_000_000):
    """🧗 High-Base 15m-Dip — strong name in a high base whose intraday dip is deep on 15m
    while the daily stays calm. Validated 2026-07-08 (+1.86/PF1.31/5-6yr, 6σ vs random)."""
    from highbase_scan import highbase_scan
    try:
        return _scan_cached(f"highbase:{max_age_days}:{dv_floor}",
                            lambda: highbase_scan(max_age_days=max_age_days, dv_floor=dv_floor))
    except Exception as e:
        log.exception("highbase scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/edge-fires")
def api_edge_fires(tickers: str = ""):
    """ticker → parallel EDGE-setup fires (label + signal date), aggregated from the same
    TTL-cached scans the Edge board runs. Full map is cached once; `tickers` only filters
    the response. Powers cross-panel confluence columns (e.g. 🧬 Robust Seqs EDGE column)."""
    def _build():
        from concurrent.futures import ThreadPoolExecutor
        srcs = [
            ("Capit",    lambda: api_atomic_scan(),            lambda r: r.get("post_capit")),
            ("CORE",     lambda: api_atomic_scan(),            lambda r: not r.get("post_capit")),
            ("GEM1",     lambda: api_t1_capbounce_scan(),      None),
            ("Z11-fam",  lambda: api_z11_t11_scan(),           None),
            ("G3",       lambda: api_g3_gap_scan(),            None),
            ("L43",      lambda: api_l43_triple_scan(),        None),
            ("Engulf",   lambda: api_engulf_scan(),            None),
            ("Sweep",    lambda: api_sweep_scan(),             None),
            ("Absorb→P", lambda: api_absorption_p_scan(),      None),
            ("D+L1",     lambda: api_d_l1_scan(),              None),
            ("Washout",  lambda: api_washout_reversal_scan(),  None),
            ("1H-bot",   lambda: api_h1_bottom_scan(),         None),
            ("Spring",   lambda: api_wyckoff_spring_scan(),    None),
            ("QZ-Capit", lambda: api_qz_capit_scan(),          None),
            ("Confluence", lambda: api_confluence_scan(),      None),
            ("G3-Abs",   lambda: api_g3abs_scan(),             None),
            ("T6-SC",    lambda: api_t6_sc_scan(),             None),
            ("P55",      lambda: api_p55_setup_scan(),         None),
            ("Parabola", lambda: api_p_parabola_scan(),        None),
        ]
        def _one(item):
            label, fn, keep = item
            try:
                d = fn() or {}
                return [(label, r) for r in d.get("rows", []) if keep is None or keep(r)]
            except Exception:
                return []
        fires: dict = {}
        with ThreadPoolExecutor(max_workers=8) as ex:
            for pairs in ex.map(_one, srcs):
                for label, r in pairs:
                    tk = r.get("ticker")
                    dt = r.get("signal_date") or r.get("date") or ""
                    if not tk:
                        continue
                    cur = fires.setdefault(tk, {})
                    if label not in cur or dt > cur[label]:
                        cur[label] = dt
        return {"fires": {tk: [{"edge": e, "date": d} for e, d in sorted(v.items(), key=lambda x: x[1], reverse=True)]
                          for tk, v in fires.items()}}
    try:
        full = _scan_cached("edgefires", _build, ttl=600)
        want = {t.strip().upper() for t in tickers.split(",") if t.strip()}
        f = full["fires"]
        return {"fires": {tk: v for tk, v in f.items() if tk in want} if want else f}
    except Exception as e:
        log.exception("edge fires failed")
        return {"fires": {}, "error": str(e)}


@app.get("/api/edge-replay")
def api_edge_replay(setup: str = "all", months: int = 36, dv_floor: float = 3_000_000,
                    mode: str = "trail", stop: float = 0.10, target: float = 0.25,
                    trail: float = 0.25, maxh: int = 60, with_trades: bool = False,
                    slip: float = None, atr_k: float = 12.0):
    """Unified backtest of ALL Edge setups with one path-sim engine (entry@next-open,
    stop-first, GAP-REALISTIC fills, 15bps, cooldown-5). setup='all' → head-to-head;
    a name → per-year + trade list. exit mode 'trail' or 'bracket'. slip overrides the
    15bps default (e.g. slip=0.003 = 2× stress run — backtest-expert discipline)."""
    from edge_replay import edge_replay
    try:
        # cache the RESULT (not just the frame) — the 20-setup path-sim re-runs on every
        # request and is heavy (~60-90s under CPU load); a repeated identical Run is instant.
        key = f"edgereplay:{setup}:{months}:{dv_floor}:{mode}:{stop}:{target}:{trail}:{maxh}:{with_trades}:{slip}:{atr_k}"
        return _scan_cached(key, lambda: edge_replay(
            setup=setup, months=months, dv_floor=dv_floor, mode=mode,
            stop=stop, target=target, trail=trail, maxh=maxh,
            with_trades=with_trades, slip=slip, atr_k=atr_k), ttl=3600)
    except Exception as e:
        log.exception("edge replay failed")
        return {"rows": [], "error": str(e)}


@app.get("/api/spike-radar")
def api_spike_radar(dv_floor: float = 2_000_000, price_min: float = 3.0, limit: int = 120):
    """🎆 Spike-Radar — volatility/spike-probability watchlist (NOT a buy list).
    Year-stable cells from the pre-breakout study; direction needs an Edge anchor."""
    try:
        from spike_radar import scan
        return _scan_cached(f"spikeradar:{dv_floor}:{price_min}:{limit}",
                            lambda: scan(dv_floor, price_min, limit), ttl=900)
    except Exception as e:
        log.exception("spike radar failed")
        return {"rows": [], "error": str(e)}


@app.get("/api/edge-overfit")
def api_edge_overfit(refresh: bool = False, months: int = 62, trials: int = 100):
    """DSR + PBO overfitting stats for the Edge setups (overfit_stats.py math,
    Bailey & López de Prado). Serves the cached edge_overfit.json; refresh=true
    recomputes (heavy: full 62mo path-sim over all setups, minutes)."""
    import json as _json, os as _os
    path = _os.path.join(_os.path.dirname(__file__), "edge_overfit.json")
    try:
        if not refresh and _os.path.exists(path):
            with open(path) as f:
                return _json.load(f)
        from edge_overfit import run as _run
        return _scan_cached(f"edgeoverfit:{months}:{trials}",
                            lambda: _run(months=months, n_trials=trials), ttl=86400)
    except Exception as e:
        log.exception("edge overfit failed")
        return {"rows": [], "error": str(e)}


@app.get("/api/edge-tearsheet")
def api_edge_tearsheet(setup: str, months: int = 62, refresh: bool = False):
    """quantstats HTML tearsheet of a setup's equal-slot portfolio curve
    (equity, drawdown depth+duration, rolling Sharpe, monthly heatmap).
    Cached on disk per (setup, months); refresh=true regenerates."""
    from fastapi.responses import FileResponse
    import os as _os
    from edge_tearsheet import make_tearsheet, OUT_DIR, _slug
    try:
        path = _os.path.join(OUT_DIR, f"{_slug(setup)}_{months}mo.html")
        if refresh or not _os.path.exists(path):
            r = make_tearsheet(setup, months=months)
            if "error" in r:
                return r
            path = r["path"]
        return FileResponse(path, media_type="text/html")
    except Exception as e:
        log.exception("edge tearsheet failed")
        return {"error": str(e)}


@app.get("/api/absorption-p-scan")
def api_absorption_p_scan(max_age_days: int = 4, dv_floor: float = 2_000_000):
    """Live scan for the ABSORPTION → P reversal flagship (2026-06 research): a validated
    oversold absorption combo (distribution T/Z + absorption-L + RSI2-extreme, RSI14 30-45)
    confirmed by a P-signal within 3 bars → enter@P. Validated: any-P +1.70%/win57%/6yr;
    P50 +2.29%/win61%. Tier by P-type (premium=P50). Candidates only."""
    from absorption_p_scan import absorption_p_scan
    try:
        return _scan_cached(f"absp:{max_age_days}:{dv_floor}",
                            lambda: absorption_p_scan(max_age_days=max_age_days, dv_floor=dv_floor))
    except Exception as e:
        log.exception("absorption-p scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/z11-t11-scan")
def api_z11_t11_scan(max_age_days: int = 6, dv_floor: float = 2_000_000,
                     require_l12: bool = False, require_sharp_l: bool = False):
    """Live scan for the oversold-reversal FAMILY (2026-06): bear anchor (Z11/Z3/Z1G/Z5)
    while RSI14 30-45 → T3/T5 confirm next bar → T11/T12 resolution at +2 → enter@T11/T12
    (next-open), −12% stop, 20-bar. fwd_20d screen: Z11 +2.04/win55 (flagship), Z3 +2.47/
    win58 (robust), Z1G +2.67/win59 (clustered — market-dip play), Z5 +1.30/win54. All
    survived 2022. Tier: premium=Z11/Z3 · dip=Z1G · medium=Z5. Candidates only."""
    from z11_t11_scan import z11_t11_scan
    try:
        return _scan_cached(f"z11t11:{max_age_days}:{dv_floor}:{require_l12}:{require_sharp_l}",
                            lambda: z11_t11_scan(max_age_days=max_age_days, dv_floor=dv_floor,
                                                 require_l12=require_l12, require_sharp_l=require_sharp_l))
    except Exception as e:
        log.exception("z11-t11 scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/wyckoff-spring-scan")
def api_wyckoff_spring_scan(max_age_days: int = 8, dv_floor: float = 2_000_000,
                            mode: str = "spring"):
    """Live scan for the WYCKOFF SPRING accumulation entry (2026-06-27 research): the
    shakeout below TR support (sellers trapped, reclaimed) — the validated low-risk entry,
    NOT the breakout (no edge, survivorship). w2_spring + RSI 35-45 + bull-T + non-VB:
    med +1.06%/win 54%/6-6yr. Premium = gap=G3-V (+2.87/win61) / l5=PS-R2L. Schematic #2
    (no-spring) does not validate. Enter@spring, stop below spring low. Candidates only."""
    from wyckoff_spring_scan import wyckoff_spring_scan
    try:
        return _scan_cached(f"wyspring:{max_age_days}:{dv_floor}:{mode}",
                            lambda: wyckoff_spring_scan(max_age_days=max_age_days, dv_floor=dv_floor, mode=mode))
    except Exception as e:
        log.exception("wyckoff-spring scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/p-parabola-scan")
def api_p_parabola_scan(max_age_days: int = 4, dv_floor: float = 1_000_000, limit: int = 120):
    """Live scan for the P PARABOLA RIDE trend-follow setup (2026-06 research):
    any P-signal + a clean accumulation fingerprint (≥50% strong closes · non-VB ·
    Z-absent · RSI rising · advanced) → ride with a 25% trailing stop. Validated 2024-26:
    med≈0, mean +5-6%, win ~46-48%, edge in the tail. Signal-agnostic. Candidates only."""
    from p_parabola_scan import p_parabola_scan
    def _build():
        d = p_parabola_scan(max_age_days=max_age_days, dv_floor=dv_floor, limit=limit)
        # 🏆 RS enrich (validated 2026-07-15, paraf.py): RS-intact is the ONE axis that lifts the
        # trend-ride Parabola — mean +1.41→+2.60, median −1.33→−0.10, win 47→50 (it's orthogonal:
        # RS = relative strength, Parabola = absolute momentum; charged/energy is correlated → no
        # lift). RS∧momentum-sector = mean +3.49, tail 2× (the SNDK profile). Filters the risk-off
        # defensive-drift names Parabola otherwise floods on.
        try:
            import edge_replay as ER
            grp, _ = ER._frame(60, 3_000_000)
            for r in d.get("rows", []):
                g = grp.get(r["ticker"])
                if g is None:
                    continue
                # use the LIVE-ETF helper (not the frame's rs_intact column) — the etf parquet can
                # lag the DB by a day, which NaNs the last frame bar and hides every badge.
                sec_i, spy_i, has = _rs_flags(g, r["ticker"])
                if sec_i:
                    r.setdefault("atoms", []).append("💪sec-lead" if spy_i is False else "🏆RS")
        except Exception:
            log.debug("parabola RS enrich skipped", exc_info=True)
        return d
    try:
        return _scan_cached(f"parab:{max_age_days}:{dv_floor}:{limit}", _build)
    except Exception as e:
        log.exception("p parabola scan failed")
        return {"rows": [], "count": 0, "error": str(e)}


def _bench(payload: dict, trades_key: str = "trades", date_key: str = "signal_date",
           stats_key: str = "stats", rule: str = "stop15") -> dict:
    """Attach the same-window RANDOM-BASKET baseline to a journal payload (2026-07-17).

    Load-bearing: these journals exit on a 20-bar hold (+100% target hits ~0.2%, so the
    target is decorative), and a 20-bar hold wins ~55-59% on ANY liquid stock in a bull
    window. Read alone, their win% measures the market. Measured: the Atomic journal's
    73.1%/+5.49% vs a random basket on its OWN dates = 57.9%/+2.62% (win +15.2pp but mean
    only +0.59σ); the 🔥Capit→Atom replay's 58.9%/+2.83% vs random 55.5%/+2.60% = +0.32σ,
    i.e. indistinguishable. Never surface the raw win% without this. Fails open — a missing
    cache just omits the block."""
    try:
        import journal_bench as JB
        rows = payload.get(trades_key) or []
        dates = [str(r.get(date_key))[:10] for r in rows if r.get(date_key)]
        JB.annotate(payload.get(stats_key) or payload, dates, rule=rule)
    except Exception:
        log.debug("journal bench skipped", exc_info=True)
    return payload


@app.get("/api/atomic-journal")
def api_atomic_journal():
    """Separate paper-trading journal for the atomic weak-close gap-up edge."""
    from ai_journal.atomic_journal import summary
    try:
        d = summary()
        # benchmark the CLOSED record against a random basket on the same signal dates
        return _bench(d, trades_key="closed")
    except Exception as e:
        log.exception("atomic journal failed"); return {"open": [], "closed": [], "error": str(e)}


@app.post("/api/atomic-journal/open")
def api_atomic_journal_open(top: int = 15, min_score: int = 70):
    """Open paper positions from today's atomic scan (regime-sized)."""
    from ai_journal.atomic_journal import open_from_scan
    try:
        return open_from_scan(top=top, min_score=min_score)
    except Exception as e:
        log.exception("atomic open failed"); return {"opened": [], "error": str(e)}


@app.post("/api/atomic-journal/grade")
def api_atomic_journal_grade():
    """Walk forward the open atomic positions; close on stop/target/horizon."""
    from ai_journal.atomic_journal import grade
    try:
        return grade()
    except Exception as e:
        log.exception("atomic grade failed"); return {"graded": 0, "error": str(e)}


@app.get("/api/atomic-journal/replay")
def api_atomic_journal_replay(months: int = 6, universe: str = "", min_score: int = 70,
                              capit_window: int = 15):
    """Historical backtest of the Atomic weak-close gap-up edge (entry next-open,
    -15% stop / +100% target / 20-bar). ≥$16 OR prior-B+-capit rescue; post-capit boosted.
    Builds the track record retroactively."""
    from ai_journal.atomic_journal import replay
    try:
        return _bench(replay(months=months, universe=(universe or None), min_score=min_score,
                             capit_window=capit_window, limit=1_000_000))  # all trades → per-month
    except Exception as e:
        log.exception("atomic replay failed"); return {"trades": [], "stats": {}, "error": str(e)}


@app.get("/api/capit-atom-journal/replay")
def api_capit_atom_journal_replay(months: int = 12, universe: str = "", min_score: int = 70,
                                  capit_window: int = 15, manual: bool = False,
                                  entry_pct: float = 0.0, target_pct: float = 0.0,
                                  stop_pct: float = 0.0, hold: int = 20, entry_win: int = 5):
    """Capit→Atomic CONFLUENCE journal — the premium subset of the Atomic edge: a
    weak-close gap-up that FOLLOWS a recent B+ capitulation (≤capit_window days) on the
    same ticker. Same Atomic rules (entry next-open, -15% stop / +100% target / 20-bar),
    filtered to 🔥post-capit trades only. Validated: win ~67%, med +4.2% vs +1.4%.

    MANUAL (manual=true): hand-entered limit entry_pct / target_pct / stop_pct / hold —
    same path-sim as the Capit journal, to filter the confluence entries by your own rules."""
    from ai_journal.atomic_journal import replay
    try:
        d = replay(months=months, universe=(universe or None), min_score=min_score,
                   capit_window=capit_window, conf_only=True, manual=manual,
                   entry_pct=entry_pct, target_pct=target_pct, stop_pct=stop_pct,
                   hold=hold, entry_win=entry_win, limit=1_000_000)
        # only meaningful for the PRODUCTION rule — a manual entry/target/stop/hold is a
        # different exit than the baseline replays, so the comparison would be apples/oranges
        return d if manual else _bench(d)
    except Exception as e:
        log.exception("capit-atom replay failed"); return {"trades": [], "stats": {}, "error": str(e)}


@app.get("/api/capit-atom-journal/prebuy")
def api_capit_atom_prebuy(max_age_days: int = 5, capit_window: int = 15, dv_floor: float = 500_000):
    """Live Capit→Atomic PreBuy scan — atomic signals that follow a recent B+ capitulation.
    Returns only post_capit=True rows from atomic_scan, sorted by score desc, as buy candidates."""
    from ai_journal.atomic_scan import atomic_scan
    try:
        result = atomic_scan(max_age_days=max_age_days, dv_floor=dv_floor, capit_window=capit_window)
        rows = [r for r in result.get("rows", []) if r.get("post_capit")]
        rows.sort(key=lambda x: (-x.get("score", 0), x.get("age_days", 99)))
        return {"rows": rows, "count": len(rows), "as_of": result.get("as_of"),
                "regime": result.get("regime"), "capit_window": capit_window}
    except Exception as e:
        log.exception("capit-atom prebuy failed"); return {"rows": [], "count": 0, "error": str(e)}


# ── Capit Journal — paper-trading journal for the validated capitulation-bounce edge ──
@app.get("/api/capit-scan")
def api_capit_scan(max_age_days: int = 3, universe: str = ""):
    """Live capitulation-bounce candidates (L34/L46 + RSI<30 + CCI<-100, knife-guard)."""
    from ai_journal.capit_scan import capit_scan
    try:
        return capit_scan(max_age_days=max_age_days, universe=(universe or None))
    except Exception as e:
        log.exception("capit scan failed"); return {"rows": [], "error": str(e)}


@app.get("/api/capit-journal")
def api_capit_journal():
    """Separate paper-trading journal for the capitulation-bounce edge."""
    from ai_journal.capit_journal import summary
    try:
        # 'cat35' — this journal holds through a -35% floor with NO tight stop, so its
        # baseline must use that exit too (a -15%-stopped basket is a different strategy).
        return _bench(summary(), trades_key="closed", rule="cat35")
    except Exception as e:
        log.exception("capit journal failed"); return {"open": [], "closed": [], "error": str(e)}


@app.post("/api/capit-journal/open")
def api_capit_journal_open(top: int = 20, min_score: int = 60, universe: str = ""):
    """Auto-open paper positions from today's capit scan (regime-sized, date-stamped)."""
    from ai_journal.capit_journal import open_from_scan
    try:
        return open_from_scan(top=top, min_score=min_score, universe=(universe or None))
    except Exception as e:
        log.exception("capit open failed"); return {"opened": [], "error": str(e)}


@app.post("/api/capit-journal/grade")
def api_capit_journal_grade():
    """Walk forward the open capit positions; exit on -35% catastrophe floor or 20-bar hold."""
    from ai_journal.capit_journal import grade
    try:
        return grade()
    except Exception as e:
        log.exception("capit grade failed"); return {"graded": 0, "error": str(e)}


@app.get("/api/capit-journal/replay")
def api_capit_journal_replay(months: int = 6, universe: str = "", min_score: int = 60,
                             recipe: str = "B", entry_pct: float = 0.0, target_pct: float = 0.0,
                             stop_pct: float = 0.0, hold: int = 20, entry_win: int = 5):
    """Historical backtest of the Capit edge over the last `months` (journal rules:
    entry next-open, hold 20, -35% floor). recipe = B (production) | e2 | A | baseline
    — for the A/B/stability bake-off. Builds the track record retroactively.

    MANUAL params (all 0 = production): entry_pct = limit % below signal close,
    target_pct = take-profit %, stop_pct = stop-loss %, hold = max bars, entry_win =
    bars the limit stays live. Every trade also returns mfe/mae (up/down spike %)."""
    from ai_journal.capit_journal import replay
    try:
        d = replay(months=months, universe=(universe or None), min_score=min_score, recipe=recipe,
                   entry_pct=entry_pct, target_pct=target_pct, stop_pct=stop_pct,
                   hold=hold, entry_win=entry_win,
                   limit=1_000_000)   # all trades → per-month detail
        # baseline only for the PRODUCTION exit — a hand-entered entry/target/stop/hold is a
        # different strategy than the cat35 basket, so the comparison would mislead
        manual = any((entry_pct, target_pct, stop_pct)) or hold != 20
        return d if manual else _bench(d, rule="cat35")
    except Exception as e:
        log.exception("capit replay failed"); return {"trades": [], "stats": {}, "error": str(e)}


@app.get("/api/journal/replay")
def api_ai_journal_replay(months: int = 6, top_n: int = 12, universe: str = ""):
    """Historical backtest of the AI Journal's deterministic substrate (rails candidate
    pool + ATR exit), WITHOUT the LLM — the underlying edge the agent draws from."""
    from ai_journal.ai_replay import replay
    try:
        return replay(months=months, top_n=top_n, universe=(universe or None))
    except Exception as e:
        log.exception("ai journal replay failed"); return {"trades": [], "stats": {}, "error": str(e)}


@app.get("/api/zone-events/board")
def zone_events_board(zone_def: str = "spike", max_age_days: int = 20, min_oos: float = 55.0):
    """Setups Board: recent tickers that built an OOS-holding lead-in sequence, with
    score, probability-up (= OOS win%), why, last price, sector and journal status."""
    from ai_journal.zone_events import sequence_board
    try:
        return sequence_board(zone_def=zone_def, max_age_days=max_age_days, min_oos=min_oos)
    except Exception as e:
        log.exception("sequence board failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/zone-events/combo-board")
def zone_events_combo_board(event_types: str = "retest,exit_up,exit_down",
                            vol_min: float = 5.0, horizon: int = 10, ways: int = 2,
                            min_n: int = 40, max_age_days: int = 10):
    """Combos Board: across retest/breakout(exit_up)/spring(exit_down), recent
    tickers satisfying an OOS-holding combo, scored for BUY quality (OOS win +
    lift + confirmed-flip bonus + recency)."""
    from ai_journal.zone_events import combo_board
    ets = [e.strip() for e in event_types.split(",") if e.strip()]
    try:
        return combo_board(event_types=ets, vol_min=vol_min, horizon=horizon,
                           ways=ways, min_n=min_n, max_age_days=max_age_days)
    except Exception as e:
        log.exception("combo board failed")
        return {"rows": [], "count": 0, "error": str(e)}


@app.get("/api/zone-events/sequence-tickers")
def zone_events_sequence_tickers(seq: str, event_type: str = "exit_up",
                                 zone_def: str = "spike", depth: int = 4,
                                 max_age_days: int = 60):
    """Drill-down for a clicked miner sequence: the recent tickers that built it.
    `seq` = comma-separated 'signal@-k' tokens (k=0 = exit bar)."""
    from ai_journal.zone_events import sequence_tickers
    try:
        return sequence_tickers(seq=seq, event_type=event_type, zone_def=zone_def,
                               depth=depth, max_age_days=max_age_days)
    except Exception as e:
        log.exception("sequence-tickers failed")
        return {"seq": seq, "tickers": [], "count": 0, "error": str(e)}


@app.get("/api/zone-events/combos")
def zone_events_combos(event_type: str = "retest", vol_min: float = 5.0,
                       lb_max: int = 90, horizon: int = 10, first_only: bool = True,
                       min_n: int = 40, anchor: str | None = None, top: int = 15,
                       ways: int = 2):
    """Top feature COMBINATIONS (2- or 3-way) for one zone event type, ranked by
    forward-edge lift, with in-sample/out-of-sample win split. anchor=tz_up_next3
    → best partners for the T/Z follow-through."""
    from ai_journal.zone_events import combo_lift
    try:
        return combo_lift(event_type=event_type, vol_min=vol_min, lb_max=lb_max,
                          horizon=horizon, first_only=first_only, min_n=min_n,
                          anchor=anchor or None, top=top, ways=ways)
    except Exception as e:
        log.exception("zone-events combos failed")
        return {"best": [], "worst": [], "error": str(e)}


_ticker_info_cache: dict = {}
_TICKER_INFO_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=4, thread_name_prefix="ticker-info")

@app.get("/api/ticker-info/{ticker}")
def api_ticker_info(ticker: str):
    t = ticker.upper()
    if t in _ticker_info_cache:
        return _ticker_info_cache[t]
    try:
        from data_massive import get_ticker_info
        info = get_ticker_info(t)
        result = {
            "ticker":   t,
            "name":     info.get("name") or t,
            "sector":   info.get("sector") or "",
            "industry": info.get("industry") or "",
        }
    except Exception:
        result = {"ticker": t, "name": t, "sector": "", "industry": ""}
    _ticker_info_cache[t] = result
    return result


@app.post("/api/ticker-info-batch")
def api_ticker_info_batch(body: dict):
    """Batch sector/name lookup for up to 200 tickers. Returns {ticker: {sector,...}}."""
    tickers = [str(t).upper() for t in (body.get("tickers") or [])[:200]]
    result: dict = {}

    need_fetch: list[str] = []
    for t in tickers:
        if t in _ticker_info_cache:
            result[t] = _ticker_info_cache[t]
        else:
            need_fetch.append(t)

    if need_fetch:
        def _fetch_one(t: str):
            try:
                from data_massive import get_ticker_info
                info = get_ticker_info(t)
                r = {
                    "ticker":   t,
                    "name":     info.get("name") or t,
                    "sector":   info.get("sector") or "",
                    "industry": info.get("industry") or "",
                }
            except Exception:
                r = {"ticker": t, "name": t, "sector": "", "industry": ""}
            _ticker_info_cache[t] = r
            return t, r

        # One SHARED 4-worker pool for every batch request (2026-10-21): a fresh 8-worker pool per
        # request let several concurrent batches open 24+ vendor connections after a restart and
        # choke the server thread pool. The vendor call itself is also gated by a 4-slot semaphore
        # and persisted in data/ticker_info_cache.json, so after the first warm-up nothing is fetched.
        futures = {_TICKER_INFO_POOL.submit(_fetch_one, t): t for t in need_fetch}
        done, _ = concurrent.futures.wait(futures, timeout=15)
        try:
            from data_massive import _info_flush
            _info_flush(force=True)
        except Exception:
            pass

        for fut in done:
            try:
                t, r = fut.result()
                result[t] = r
            except Exception:
                pass

        for t in need_fetch:
            if t not in result:
                result[t] = {"ticker": t, "name": t, "sector": "", "industry": ""}

    return result


@app.get("/api/signals/{ticker}")
def api_signals(ticker: str, tf: str = "1d", bars: int = 150):
    try:
        df    = fetch_ohlcv(ticker, interval=tf, bars=bars)
        sigs  = compute_signals(df)
        wlnbb = compute_wlnbb(df)
        scores = score_bars(sigs["sig_id"], wlnbb)
        out   = df.join(sigs).join(wlnbb).join(scores)
        rows  = _df_to_records(out)
        if tf in ("4h", "1h", "30m", "15m"):          # epoch seconds, as in api_bar_signals: the day alone left ONE candle per day on the chart (2026-12-27)
            for r, t in zip(rows, out.index):
                r["date"] = int(t.timestamp())
        return rows
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/api/studio/live-tail/{ticker}")
def api_studio_live_tail(ticker: str, after: str = "", tf: str = "1d"):
    """Today's LIVE forming 1d bar(s) + signals from Massive, to append onto the
    DB chart (which ends at the last enriched bar). Returns bars with date > `after`
    (the client's last DB bar date) in the compact studioBars row shape.

    Only returns data while the US regular session is live ("when the market opens,
    start forming the bar") — pre-open/after-close → []. 15-min delayed is fine for
    context. Reuses api_bar_signals (full engine suite, Massive primary source)."""
    try:
        from premarket_cache import _regular_session_open
        if not _regular_session_open():
            return {"bars": [], "reason": "market_closed"}
        rows = api_bar_signals(ticker, tf="1d", bars=210)
        after = (after or "")[:10]
        out = []
        for b in rows:
            d = str(b.get("date") or "")[:10]
            if not d or (after and d <= after):
                continue
            tzs = str(b.get("tz") or "")
            out.append({
                "date": d,
                "open": b.get("open"), "high": b.get("high"),
                "low": b.get("low"), "close": b.get("close"), "volume": b.get("volume"),
                "vol_bucket": b.get("vol_bucket") or "",
                "t_sig": tzs if tzs.startswith("T") else "",
                "z_sig": tzs if tzs.startswith("Z") else "",
                "l_sig": b.get("l_chart") or b.get("l") or "",
                "composite_full_suffix": "",          # not computed in live path
                "bar_body_wick": b.get("bar_body_wick") or "",
                "bar_gap_range": b.get("bar_gap_range") or "",
                "bar_line5": b.get("bar_line5") or "",
                "wyc_stage": "", "wt_stage": "",
                "forming": True,
            })
        return {"bars": out}
    except Exception as e:
        log.warning("live-tail %s: %s", ticker, e)
        return {"bars": [], "error": str(e)}


@app.get("/api/wlnbb/{ticker}")
def api_wlnbb(ticker: str, tf: str = "1d", bars: int = 150):
    try:
        df    = fetch_ohlcv(ticker, interval=tf, bars=bars)
        wlnbb = compute_wlnbb(df)
        out   = df.join(wlnbb)
        return _df_to_records(out)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/api/watchlist")
def api_watchlist(
    tickers: str = Query(..., description="Comma-separated tickers"),
    tf: str = "1d",
):
    result = []
    for raw in tickers.split(","):
        ticker = raw.strip().upper()
        if not ticker:
            continue
        try:
            df   = fetch_ohlcv(ticker, interval=tf, bars=10)
            sigs = compute_signals(df)
            last = df.iloc[-1]
            prev = df.iloc[-2] if len(df) > 1 else last
            pct  = round(
                (float(last["close"]) - float(prev["close"]))
                / float(prev["close"]) * 100, 2
            )
            sig = sigs.iloc[-1]

            try:
                wlnbb = compute_wlnbb(df)
                bull_score, bear_score = score_last_bar(int(sig["sig_id"]), wlnbb)
                last_w = wlnbb.iloc[-1]
                l_sig       = l_signal_label(last_w)
                vol_bucket  = str(last_w.get("vol_bucket", ""))
                candle_dir  = str(last_w.get("candle_dir", ""))
                l_combo     = str(last_w.get("l_combo", "NONE"))
                blue        = bool(last_w.get("BLUE", False))
                cci_ready   = bool(last_w.get("CCI_READY", False))
                pre_pump    = bool(last_w.get("PRE_PUMP", False))
            except Exception:
                bull_score, bear_score = 0, 0
                l_sig = vol_bucket = candle_dir = ""
                l_combo = "NONE"
                blue = cci_ready = pre_pump = False

            result.append({
                "ticker":      ticker,
                "price":       round(float(last["close"]), 2),
                "change_pct":  pct,
                "sig_id":      int(sig["sig_id"]),
                "sig_name":    str(sig["sig_name"]),
                "is_bull":     bool(sig["is_bull"]),
                "is_bear":     bool(sig["is_bear"]),
                "bull_score":  bull_score,
                "bear_score":  bear_score,
                "l_signal":    l_sig,
                "vol_bucket":  vol_bucket,
                "candle_dir":  candle_dir,
                "l_combo":     l_combo,
                "blue":        blue,
                "cci_ready":   cci_ready,
                "pre_pump":    pre_pump,
            })
        except Exception as exc:
            result.append({"ticker": ticker, "error": str(exc)})
    return result


@app.get("/api/watchlist/saved")
def api_watchlist_saved():
    return {"tickers": load_watchlist()}


@app.post("/api/watchlist/save")
def api_watchlist_save(body: dict):
    tickers = body.get("tickers", [])
    save_watchlist(tickers)
    return {"status": "ok", "count": len(tickers)}


@app.get("/api/predict/{ticker}")
def api_predict(ticker: str, tf: str = "1d"):
    try:
        from predictor import compute_tz_stats, compute_tz_matrix, get_last_tz_signals
        df    = fetch_ohlcv(ticker, interval=tf, bars=5000)
        sigs  = compute_signals(df)
        full  = df.join(sigs)
        tz    = predict_next(full)
        tz_stats  = compute_tz_stats(full)
        tz_matrix = compute_tz_matrix(full)

        wlnbb = compute_wlnbb(df)
        full_w = full.join(wlnbb)
        l_preds = predict_l_next(full_w)

        last_tz = get_last_tz_signals(full, n=5)

        return {**tz, **l_preds, "tz_stats": tz_stats, "tz_matrix": tz_matrix,
                "last_tz_signals": last_tz}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/predict-sequence/{ticker}")
def api_predict_sequence(ticker: str, body: dict, tf: str = "1d"):
    """
    Predict next T/Z signal for an arbitrary N-bar sequence on a specific ticker.
    body: { "sequence": ["T1", null, "T2G", "T1"], "tf": "1d" }
    null in sequence = wildcard (any signal).
    """
    try:
        from predictor import predict_sequence
        sequence = body.get("sequence", [])
        interval = body.get("tf", tf)
        df   = fetch_ohlcv(ticker, interval=interval, bars=5000)
        sigs = compute_signals(df)
        full = df.join(sigs)
        return predict_sequence(full, sequence)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/api/l-predict/{ticker}")
def api_l_predict(ticker: str, tf: str = "1d"):
    try:
        df    = fetch_ohlcv(ticker, interval=tf, bars=5000)
        wlnbb = compute_wlnbb(df)
        return predict_l_next(wlnbb)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/api/pooled-predict/{ticker}")
def api_pooled_predict(ticker: str, tf: str = "1d", universe: str = "sp500"):
    try:
        from pooled_stats import get_pooled_predict, get_pooled_tz_freq, get_pooled_tz_matrix
        df    = fetch_ohlcv(ticker, interval=tf, bars=5000)
        sigs  = compute_signals(df)
        wlnbb = compute_wlnbb(df)

        sig_ids  = sigs["sig_id"].to_numpy()
        l_combos = wlnbb["l_combo"].values

        sig_seq_3 = tuple(int(s) for s in sig_ids[-3:])
        sig_seq_2 = tuple(int(s) for s in sig_ids[-2:])
        l_seq_3   = tuple(str(l) for l in l_combos[-3:])
        l_seq_2   = tuple(str(l) for l in l_combos[-2:])

        result = get_pooled_predict(sig_seq_3, sig_seq_2, l_seq_3, l_seq_2,
                                    universe=universe, interval=tf)
        result["bench_tz_stats"]  = get_pooled_tz_freq(universe, tf)
        result["bench_tz_matrix"] = get_pooled_tz_matrix(universe, tf)
        return result
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/pooled-stats/build")
def api_pooled_stats_build(
    background_tasks: BackgroundTasks,
    universe: str = "sp500",
    interval: str = "1d",
    max_tickers: int = 2000,
):
    from pooled_stats import build_pooled_stats, get_pooled_state
    if get_pooled_state().get("running"):
        raise HTTPException(status_code=409, detail="Pooled stats build already running")
    background_tasks.add_task(build_pooled_stats, universe, interval, 6, max_tickers)
    return {"ok": True, "universe": universe, "interval": interval}


@app.get("/api/pooled-stats/status")
def api_pooled_stats_status(universe: str = "sp500", interval: str = "1d"):
    from pooled_stats import get_pooled_status, get_pooled_state
    data  = get_pooled_status(universe, interval)
    state = get_pooled_state()
    return {"data": data, "job": state}


@app.get("/api/tz-l-stats/{ticker}")
def api_tz_l_stats(ticker: str, tf: str = "1d"):
    try:
        def _matrix(sym):
            d = fetch_ohlcv(sym, interval=tf, bars=5000)
            return compute_tz_l_matrix(compute_signals(d).join(compute_wlnbb(d)))

        matrix = _matrix(ticker.upper())
        try:    bench_spy = _matrix("SPY")
        except: bench_spy = None
        try:    bench_qqq = _matrix("QQQ")
        except: bench_qqq = None

        return {"matrix": matrix, "bench_spy": bench_spy, "bench_qqq": bench_qqq}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/api/scan/results")
def api_scan_results(
    tf: str = "1d",
    limit: int = 100,
    tab: str = "all",
    min_score: int = 0,
):
    try:
        results   = get_results(interval=tf, limit=limit, min_bull=min_score, tab=tab)
        last_time = get_last_scan_time(tf)
        return {"results": results, "last_scan": last_time}
    except Exception as exc:
        log.exception("scan/results error: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/scan/trigger")
def api_scan_trigger(background_tasks: BackgroundTasks, tf: str = "1d"):
    if get_scan_progress().get("running"):
        raise HTTPException(status_code=409, detail="Scan already running")
    background_tasks.add_task(run_scan, tf)
    return {"status": "scan started"}


@app.get("/api/scan/status")
def api_scan_status():
    return get_scan_progress()


@app.get("/api/combined-scan")
def api_combined_scan(
    tf: str = "1d",
    min_score: int = Query(4, ge=0, le=10),
    tab: str = "bull",
    limit: int = 100,
):
    try:
        results   = get_results(interval=tf, limit=limit, min_bull=min_score, tab=tab)
        last_time = get_last_scan_time(tf)
        return {"results": results, "last_scan": last_time}
    except Exception as exc:
        log.exception("combined-scan error: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/pump-combos")
def api_pump_combos(
    threshold: float = 2.0,
    window: int = 20,
    combo_len: int = 3,
    limit: int = 50,
):
    combos = get_pump_combos(
        threshold=threshold, window=window, combo_len=combo_len, limit=limit
    )
    return {"combos": combos, "count": len(combos)}


@app.post("/api/pump-combos/trigger")
def api_pump_trigger(
    background_tasks: BackgroundTasks,
    threshold: float = 2.0,
    window: int = 20,
    combo_len: int = 3,
):
    from scanner import get_tickers

    def _run():
        tickers = get_tickers()
        df = find_pump_combos(
            tickers,
            pump_threshold=threshold,
            pump_window=window,
            combo_len=combo_len,
        )
        save_pump_combos(df, threshold=threshold, window=window, combo_len=combo_len)
        log.info("Pump combo mining done: %d combos", len(df))

    background_tasks.add_task(_run)
    return {"status": "started", "estimated_minutes": 15}


@app.get("/api/combo-scan")
def api_combo_scan(
    signal: str = "all",
    limit: int = 200,
):
    try:
        results   = get_combo_results(signal_filter=signal, limit=limit)
        last_time = get_last_combo_scan_time()
        return {"results": results, "last_scan": last_time}
    except Exception as exc:
        log.exception("combo-scan error: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/combo-scan/trigger")
def api_combo_scan_trigger(
    background_tasks: BackgroundTasks,
    tf: str = "1d",
    n_bars: int = 3,
):
    if get_combo_scan_progress().get("running"):
        raise HTTPException(status_code=409, detail="Combo scan already running")
    background_tasks.add_task(run_combo_scan, tf, n_bars)
    return {"status": "combo scan started"}


@app.get("/api/combo-scan/status")
def api_combo_scan_status():
    return get_combo_scan_progress()


@app.get("/api/combo-scan/debug/{ticker}")
def api_combo_scan_debug(ticker: str, tf: str = "1d", rows: int = 7, n_bars: int = 3):
    import yfinance as yf
    try:
        df = yf.Ticker(ticker.upper()).history(period="90d", interval=tf, auto_adjust=True)
        if df.empty:
            raise HTTPException(status_code=404, detail=f"No data for {ticker}")
        df.columns = [c.lower() for c in df.columns]
        combo = compute_combo(df)
        active = last_n_active(combo, n_bars)

        tail = combo.tail(rows)
        signal_cols = list(COMBO_LABELS.keys())

        bar_rows = []
        for date, row in tail.iterrows():
            fired = [COMBO_LABELS[c] for c in signal_cols if row.get(c, False)]
            bar_rows.append({
                "date":    str(date.date()) if hasattr(date, "date") else str(date),
                "signals": fired,
            })

        active_labels = [COMBO_LABELS[k] for k, v in active.items() if v]

        return {
            "ticker":       ticker.upper(),
            "n_bars":       n_bars,
            "active":       active_labels,
            "bars":         bar_rows,
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/power-scan")
def api_power_scan(limit: int = 200):
    from power_engine import get_power_results, get_last_power_scan_time
    results   = get_power_results(limit=limit)
    last_time = get_last_power_scan_time()
    return {"results": results, "last_scan": last_time}


@app.post("/api/power-scan/trigger")
def api_power_scan_trigger(
    background_tasks: BackgroundTasks,
    tf: str = "1d",
    n_bars: int = 3,
):
    from power_engine import run_power_scan, get_power_scan_progress
    if get_power_scan_progress().get("running"):
        raise HTTPException(status_code=409, detail="Power scan already running")
    background_tasks.add_task(run_power_scan, tf, n_bars)
    return {"status": "power scan started"}


@app.get("/api/power-scan/status")
def api_power_scan_status():
    from power_engine import get_power_scan_progress
    return get_power_scan_progress()


# ── 260523 SuperChart endpoint ──────────────────────────────────────────────
# Returns last N bars from the same stock_stat CSV that Turbo/Ultra use, so
# any signal visible in those scans appears on the same bar here. Includes:
# T/Z signals, L-signals, line3/4/5, AD-FRESH/AD-CLUSTER, WYC Phase, PREUP/
# PREDN, plus parsed wvf_spike/psar_bull/rsi2_token convenience flags.

from analyzers.tz_wlnbb.filters_260523 import (
    parse_line5_tokens as _parse_line5_tokens,
    _to_bool,
)


@app.get("/api/superchart/{ticker}")
def api_superchart(
    ticker: str,
    universe: str = "sp500",
    tf: str = "1d",
    bars: int = 60,
    nasdaq_batch: str = "",
):
    """SuperChart full-signal sync from the same stock_stat_tz_wlnbb CSV used
    by Turbo / Ultra. Returns last N bars with all signal families joined."""
    import csv as _csv
    from datetime import datetime
    try:
        path = _tz_batch_stat_path(universe, tf, nasdaq_batch)
        if not os.path.exists(path):
            path = f"stock_stat_tz_wlnbb_{universe}_{tf}.csv"
        if not os.path.exists(path):
            raise HTTPException(
                status_code=404,
                detail=f"No stock_stat CSV for {universe}/{tf}. Run "
                       f"/api/tz-wlnbb/generate-stock-stat first.",
            )

        rows: list[dict] = []
        ticker_norm = ticker.upper()
        with open(path, newline="", encoding="utf-8") as fh:
            for row in _csv.DictReader(fh):
                if row.get("ticker", "").upper() != ticker_norm:
                    continue
                rows.append(row)
        if not rows:
            raise HTTPException(
                status_code=404,
                detail=f"Ticker {ticker} not found in {path}",
            )

        # Last N bars
        rows = rows[-max(1, bars):]

        out_bars = []
        for r in rows:
            l5 = r.get("bar_line5") or ""
            l5_tokens = _parse_line5_tokens(l5)
            out_bars.append({
                "date":            r.get("date") or r.get("bar_datetime") or "",
                "open":            r.get("open"),
                "high":            r.get("high"),
                "low":             r.get("low"),
                "close":           r.get("close"),
                "volume":          r.get("volume"),
                # T/Z
                "t_signal":        r.get("t_signal", ""),
                "z_signal":        r.get("z_signal", ""),
                "bull_priority_code": r.get("bull_priority_code", 0),
                "bear_priority_code": r.get("bear_priority_code", 0),
                # L
                "l_signal":        r.get("l_signal", ""),
                "l_digits":        r.get("l_digits", ""),
                "volume_bucket":   r.get("volume_bucket", ""),
                # line3/4/5
                "bar_body_wick":   r.get("bar_body_wick", ""),
                "bar_gap_range":   r.get("bar_gap_range", ""),
                "bar_line5":       l5,
                **l5_tokens,
                # 260523 — AD-FRESH / WYC
                "ad_fresh":        _to_bool(r.get("ad_fresh", "")),
                "ad_cluster":      _to_bool(r.get("ad_cluster", "")),
                "wyc_phase":       r.get("wyc_phase", "") or "NEUTRAL",
                "wyc_spring":      _to_bool(r.get("wyc_spring", "")),
                "wyc_sos":         _to_bool(r.get("wyc_sos", "")),
                "wyc_acc_tr":      _to_bool(r.get("wyc_acc_tr", "")),
                "wyc_markup":      _to_bool(r.get("wyc_markup", "")),
                # 260523 v3.1 — swing classification
                "swing_type":      r.get("swing_type", "") or "",
                "swing_ret":       r.get("swing_ret", ""),
                "swing_bars":      r.get("swing_bars", ""),
                "is_pivot_high":   _to_bool(r.get("is_pivot_high", "")),
                "is_pivot_low":    _to_bool(r.get("is_pivot_low", "")),
                # PREUP / PREDN
                "preup_text":      r.get("preup_signal", ""),
                "predn_text":      r.get("predn_signal", ""),
                # Composite labels
                "composite_full_label":    r.get("composite_full_label", ""),
                "composite_primary_label": r.get("composite_primary_label", ""),
                "full_suffix":             r.get("full_suffix", ""),
                # Version
                "tz_wlnbb_version": r.get("tz_wlnbb_version", ""),
                "build_marker":     r.get("build_marker", ""),
            })

        # Sync-warning: compare stock_stat mtime against today
        try:
            stat_mtime = datetime.utcfromtimestamp(os.path.getmtime(path))
            stat_age_h = (datetime.utcnow() - stat_mtime).total_seconds() / 3600.0
        except Exception:
            stat_age_h = 0.0

        response = {
            "ticker": ticker_norm,
            "tf": tf,
            "universe": universe,
            "bars": out_bars,
            "stock_stat_path": path,
            "stock_stat_age_hours": round(stat_age_h, 2),
            "tz_wlnbb_version": out_bars[-1].get("tz_wlnbb_version", "") if out_bars else "",
            "build_marker": out_bars[-1].get("build_marker", "") if out_bars else "",
        }

        # Sync warning if stock_stat is older than 24h (configurable)
        if stat_age_h > 24:
            response["data_sync_warning"] = (
                f"SuperChart stock_stat is {stat_age_h:.1f}h old "
                f"(> 24h). Trigger /api/tz-wlnbb/generate-stock-stat to resync."
            )
        return response
    except HTTPException:
        raise
    except Exception as exc:
        log.exception("superchart error")
        raise HTTPException(status_code=500, detail=str(exc))


# ── 260523 enrichment + filter helpers ──────────────────────────────────────
# Loads latest stock_stat row per ticker for ad_fresh / ad_cluster / wyc_phase
# and applies optional filter params. Pure logic lives in
# analyzers/tz_wlnbb/filters_260523.py so it is importable without FastAPI.
from analyzers.tz_wlnbb.filters_260523 import (
    enrich_with_260523 as _enrich_with_260523_pure,
    apply_260523_filters as _apply_260523_filters,
)


def _enrich_with_260523(results: list, universe: str, tf: str, nasdaq_batch: str = "") -> list:
    """Wrap the pure helper, injecting our canonical _tz_batch_stat_path resolver."""
    return _enrich_with_260523_pure(
        results, universe, tf, nasdaq_batch,
        path_resolver=_tz_batch_stat_path,
    )


# Wyckoff-faithful phase from the V2 state machine (wyckoff_v2_engine.w2_state):
#   0 idle → 1 SC → 2 AR → 3 ST → 4 SPRING → 5 SOS/JAC → 6 LPS
# Mapped to A/B/C/D per the classic accumulation schematic (A = stopping action).
_WYK_STATE_PHASE = {1: "A", 2: "A", 3: "B", 4: "C", 5: "D", 6: "D"}
_WYK_STATE_MARK  = {1: "SC", 2: "AR", 3: "ST", 4: "SPR", 5: "SOS", 6: "LPS"}


def _enrich_wyckoff_phase(results: list, universe: str) -> list:
    """OVERWRITE the RTB-column phase (`rtb_phase`) with the Wyckoff-faithful phase
    from the V2 state machine, and add the event mark. The RTB column NAME and the
    "RTB Phase" filter above the table are unchanged — both read `rtb_phase`, so the
    filter now filters this Wyckoff logic automatically (per user, 2026-07-09):
      A = SC/AR (state 1-2, stopping action)   B = ST (3)
      C = SPRING (4 — the money phase)         D = SOS/LPS (5-6, markup/breakout)
    Validated (path-sim trail25): C-Spring pays (2026 +8.2, +oversold +1.60),
    D-SOS/breakout is WORST (med −1.77) — buy the shakeout, not the breakout.
    The old RTB engine's phase was anti-predictive; this replaces its DISPLAY only."""
    tickers = [r.get("ticker") for r in results if r.get("ticker")]
    if not tickers:
        return results
    try:
        from ai_journal.db import get_analytics_conn
        a = get_analytics_conn()
        try:
            ph = ",".join("?" * len(tickers))
            df = a.execute(f"""
                SELECT ticker, w2_state FROM (
                  SELECT ticker, coalesce(w2_state,0) w2_state,
                         ROW_NUMBER() OVER (PARTITION BY ticker ORDER BY date DESC) rn
                  FROM bars WHERE universe = ? AND ticker IN ({ph})
                ) WHERE rn = 1
            """, [universe, *tickers]).fetchdf()
        finally:
            a.close()
        smap = {row["ticker"]: int(row["w2_state"]) for _, row in df.iterrows()}
    except Exception as exc:
        log.warning("wyckoff phase enrich error: %s", exc)
        return results
    for r in results:
        st = smap.get(r.get("ticker"), 0)
        r["w2_state"]  = st
        r["rtb_phase"] = _WYK_STATE_PHASE.get(st, "")   # overwrite → column + filter use it
        r["rtb_mark"]  = _WYK_STATE_MARK.get(st, "")
    return results


def _diagnose_260523_columns(results: list, requested: dict) -> list:
    """Return warning strings when the user asked to filter on a 260523
    column but the stock_stat CSV doesn't have any True/non-empty values
    for it across the result set. Common cause: stock_stat was generated
    before this code version → column is missing/all-default.

    Returns at most 5 warnings (one per requested-but-empty filter).
    """
    if not results:
        return []
    warnings: list = []
    for col, want in requested.items():
        if want is None or want == "":
            continue
        # Scan up to 200 rows for any populated value
        sample = results[:200]
        any_populated = False
        for r in sample:
            v = r.get(col)
            if v not in (None, "", False, 0, "NEUTRAL", "0"):
                any_populated = True
                break
        if not any_populated:
            warnings.append(
                f"Filter '{col}' = {want!r} requested but no row has this "
                f"column populated. Run /api/regenerate-and-audit to rebuild "
                f"stock_stat with the latest 260523 columns."
            )
            if len(warnings) >= 5:
                break
    return warnings


def _enrich_prebreak_scores(results: list, universe: str) -> list:
    """Attach prebreak_v2 / prebreak_v3 / prebreak_score (the V2 / V3 columns) from the
    DB's latest bar per ticker. The ULTRA Turbo cache does NOT carry these and the
    stock_stat-CSV enrichment doesn't either, so without this the V2/V3 columns go BLANK
    whenever the screener (re)loads the scan snapshot — e.g. when a profile filter
    triggers a fresh fetch. Additive, read-only; never touches the canonical score."""
    if not results:
        return results
    tickers = [r.get("ticker") for r in results if r.get("ticker")]
    if not tickers:
        return results
    try:
        from ai_journal.db import get_analytics_conn
        a = get_analytics_conn()
        try:
            ph = ",".join("?" * len(tickers))
            df = a.execute(f"""
                SELECT ticker, prebreak_v2, prebreak_v3, prebreak_score
                FROM bars WHERE universe=? AND ticker IN ({ph})
                QUALIFY row_number() OVER (PARTITION BY ticker ORDER BY date DESC) = 1
            """, [universe, *tickers]).fetchdf()
        finally:
            a.close()
    except Exception as exc:
        log.warning("prebreak-score enrich failed: %s", exc)
        return results
    info = {}
    for _, r in df.iterrows():
        info[str(r["ticker"])] = r
    for r in results:
        row = info.get(r.get("ticker"))
        if row is None:
            continue
        for c in ("prebreak_v2", "prebreak_v3", "prebreak_score"):
            v = row[c]
            if v is not None and not (isinstance(v, float) and v != v):  # skip None/NaN
                r[c] = float(v)
    return results


def _enrich_atomic(results: list, universe: str, lookback_n: int = 3, capit_window: int = 15) -> list:
    """Attach the 5-year-validated 'weak-close gap-up' atomic flags to each Ultra
    result row (additive, orthogonal to turbo_score). Scans each ticker's LAST
    `lookback_n` bars and keeps the MOST RECENT match (close=O + gap + R2L/EO/vol=B/
    wick=D/G3) — a signal 1-3 bars ago is still inside the entry window. Sets
    atomic_match / atomic_score / atomic_atoms / atomic_age (bars ago, 0 = latest).
    Price knife-guard: keep ≥$16, OR a cheap one IFF rescued by a recent B+ capitulation.
    🔥 post-capit (B+ capit ≤capit_window days) = the premium Capit→Atomic confluence →
    +20 boost + atomic_post_capit flag. Read-only; never touches the canonical score."""
    if not results:
        return results
    tickers = [r.get("ticker") for r in results if r.get("ticker")]
    if not tickers:
        return results
    _BULL = ("T1", "T1G", "T2", "T2G", "T3", "T4", "T5", "T6", "T9", "T10", "T11", "T12")
    try:
        from ai_journal.db import get_analytics_conn
        from ai_journal.capit_scan import capit_signal_dates, days_since_capit
        from datetime import date as _d, timedelta as _td
        a = get_analytics_conn()
        try:
            ph = ",".join("?" * len(tickers))
            df = a.execute(f"""
                SELECT ticker, date, t_sig, close, close_suffix, bar_gap_class AS gap, vol_bucket AS vol,
                       full_suffix AS sfx, CASE WHEN regexp_matches(bar_line5,'R2L') THEN 1 ELSE 0 END AS r2l,
                       row_number() OVER (PARTITION BY ticker ORDER BY date DESC) - 1 AS age
                FROM bars WHERE universe=? AND ticker IN ({ph})
                QUALIFY age < {int(lookback_n)}
                ORDER BY ticker, age
            """, [universe, *tickers]).fetchdf()
            as_of = str(a.execute("SELECT max(date) FROM bars").fetchone()[0])[:10]
            _since = str(_d.fromisoformat(as_of) - _td(days=int(lookback_n) + int(capit_window) + 5))
            capit_dates = capit_signal_dates(a, since_date=_since, universe=universe)
        finally:
            a.close()
    except Exception as exc:
        log.warning("atomic enrich failed: %s", exc)
        return results
    info = {}
    for _, r in df.iterrows():
        tk = str(r["ticker"])
        if tk in info:                      # already have a more-recent match for this ticker
            continue
        sfx = str(r["sfx"] or "")
        base = (str(r["t_sig"]) in _BULL and r["close_suffix"] == "O" and str(r["gap"]) in ("G2", "G3")
                and str(r["vol"]) != "VB")
        if not base:
            continue
        dpc = days_since_capit(capit_dates, tk, universe, r["date"])
        post_capit = dpc is not None and dpc <= capit_window
        # price knife-guard: keep ≥$16, OR a cheap one only if rescued by a recent B+ capit
        if float(r["close"] or 0) < 16 and not post_capit:
            continue
        atoms = ["close=O", "gap"]; score = 40
        if int(r["r2l"] or 0): atoms.append("R2L"); score += 25
        if sfx[:1] == "E": atoms.append("EO"); score += 15
        if r["vol"] == "B": atoms.append("vol=B"); score += 15
        if "D" in sfx[1:2]: atoms.append("wick=D"); score += 10
        if str(r["gap"]) == "G3": atoms.append("G3"); score += 10
        if post_capit: atoms.append(f"🔥post-capit{int(dpc)}d"); score += 20
        info[tk] = (min(score, 100), atoms, int(r["age"]), bool(post_capit), int(dpc) if post_capit else None)
    for r in results:
        sc, at, age, pc, cage = info.get(r.get("ticker"), (0, [], None, False, None))
        r["atomic_match"] = age is not None
        r["atomic_score"] = int(sc); r["atomic_atoms"] = at; r["atomic_age"] = age
        r["atomic_post_capit"] = pc; r["atomic_capit_age"] = cage
    return results


def _enrich_atomic_short(results: list, universe: str, lookback_n: int = 3) -> list:
    """Attach the 5-year-validated 'blow-off fade' SHORT atomic flags to each Ultra
    result row (additive, read-only). The validated short edge = a volume CLIMAX bar
    (V×5/V×10) that closes WEAK (close=O) = exhaustion → fade. +10.8…+13.4 clip25-lift,
    6/6 yrs (WHAT_ACTUALLY_WORKS.md). ⚠️ short tail risk: ~1/20 trade is a >50% squeeze.
    Scans each ticker's LAST `lookback_n` bars, keeps the MOST RECENT match. Sets
    short_match / short_score / short_atoms / short_age (bars ago, 0 = latest)."""
    if not results:
        return results
    tickers = [r.get("ticker") for r in results if r.get("ticker")]
    if not tickers:
        return results
    try:
        from ai_journal.db import get_analytics_conn
        a = get_analytics_conn()
        try:
            ph = ",".join("?" * len(tickers))
            df = a.execute(f"""
                SELECT ticker, close_suffix, sig_vol_5x AS v5, sig_vol_10x AS v10,
                       sig_vol_20x AS v20,
                       CASE WHEN regexp_matches(bar_line5,'R2H') THEN 1 ELSE 0 END AS r2h,
                       row_number() OVER (PARTITION BY ticker ORDER BY date DESC) - 1 AS age
                FROM bars WHERE universe=? AND ticker IN ({ph})
                QUALIFY age < {int(lookback_n)}
                ORDER BY ticker, age
            """, [universe, *tickers]).fetchdf()
        finally:
            a.close()
    except Exception as exc:
        log.warning("atomic-short enrich failed: %s", exc)
        return results
    info = {}
    for _, r in df.iterrows():
        tk = str(r["ticker"])
        if tk in info:                      # keep the most-recent match per ticker
            continue
        climax = bool(int(r["v5"] or 0) or int(r["v10"] or 0))
        match = (r["close_suffix"] == "O" and climax)
        if not match:
            continue
        atoms = ["c=O", "V×5"]; score = 40
        if int(r["v10"] or 0): atoms.append("V×10"); score += 25
        if int(r["v20"] or 0): atoms.append("V×20"); score += 15
        if int(r["r2h"] or 0): atoms.append("R2H"); score += 10   # overbought fade context
        info[tk] = (min(score, 100), atoms, int(r["age"]))
    for r in results:
        sc, at, age = info.get(r.get("ticker"), (0, [], None))
        r["short_match"] = age is not None
        r["short_score"] = int(sc); r["short_atoms"] = at; r["short_age"] = age
    return results


def _enrich_capitulation(results: list, universe: str, lookback_n: int = 3) -> list:
    """Attach the 5-year-validated CAPITULATION-BOUNCE long flags (additive, read-only).
    The L-line study (L_LINE_DISCOVERIES.md): an L34/L46 VSA bar in ALIGNED capitulation =
    Wyckoff selling-climax spring. CORE (required) = L34/L46 + RSI<30 + CCI<-100 — the RSI+CCI
    alignment is the key knife-guard (RSI-oversold WITHOUT deep CCI is a falling knife: e.g.
    SMX CCI -28 correctly excluded; GRRR/CPOP/RGTI with CCI<-100 correctly caught). Loose core
    median fwd_10d EXCESS +0.85 (6/6 yrs, 116k bars). FINAL refinements (this session,
    gap-aware path-sim validated):
      • 20-bar DRAWDOWN knife-guard — bounce sweet-spot is a -45..-10% flush (+1.12, 6/6);
        a >-60% collapse is a falling knife / delisting (-4.65, 0/6) → EXCLUDED from match;
        -45..-60% deepening → score penalty + ⚠deep flag.
      • RED flush + moderate vol(1.5-5x) → +1.09; volume-coil(BLUE/FRI64) bonus; blow-off(>7x)
        penalised.
      • EXIT (validated): the bounce is HELD, not stopped — hold-20 +4.6% cost-adj / 5-6 yrs;
        a -15% stop cuts it before the bounce. Sets cap_exit guidance.
    Capit survived the rigorous gap-aware path-sim that killed the breakout/momentum family —
    the one deployable edge. Scans each ticker's LAST `lookback_n` bars, keeps the MOST RECENT
    match. Sets cap_match/score/atoms/age/exit."""
    if not results:
        return results
    tickers = [r.get("ticker") for r in results if r.get("ticker")]
    if not tickers:
        return results
    try:
        from ai_journal.db import get_analytics_conn
        a = get_analytics_conn()
        try:
            ph = ",".join("?" * len(tickers))
            df = a.execute(f"""
                WITH ranked AS (
                  SELECT ticker, l_sig, rsi_14, cci_20, open, close, volume, avg_vol_20d,
                         sig_blue AS blue, sig_fri64 AS fri64, d_absorb_bear AS absb,
                         sig_t5, sig_t12,
                         lag(close,  20) OVER (PARTITION BY ticker ORDER BY date)      AS c20,
                         lag(volume,  1) OVER (PARTITION BY ticker ORDER BY date DESC)  AS v1,
                         lag(volume,  2) OVER (PARTITION BY ticker ORDER BY date DESC)  AS v2,
                         lag(rsi_14,  1) OVER (PARTITION BY ticker ORDER BY date DESC)  AS rsi_m1,
                         row_number()    OVER (PARTITION BY ticker ORDER BY date DESC) - 1 AS age
                  FROM bars WHERE universe=? AND ticker IN ({ph}) AND avg_vol_20d > 0
                )
                SELECT *,
                  CASE WHEN v1 IS NOT NULL AND v2 IS NOT NULL AND volume > v1 AND v1 > v2
                            AND rsi_m1 IS NOT NULL AND (rsi_m1 - rsi_14) BETWEEN 2 AND 10
                       THEN 1 ELSE 0 END AS vol3_ok
                FROM ranked
                WHERE age < {int(lookback_n)}
                ORDER BY ticker, age
            """, [universe, *tickers]).fetchdf()
        finally:
            a.close()
    except Exception as exc:
        log.warning("capitulation enrich failed: %s", exc)
        return results
    # Pre-scan all bars for T5/T12 + vol3 + RSI drop 2-10pt (any bar in lookback)
    vol3_by_tk: dict = {}
    for _, row in df.iterrows():
        tk = str(row["ticker"])
        if tk in vol3_by_tk:
            continue
        if int(row.get("vol3_ok", 0) or 0):
            if int(row.get("sig_t5", 0) or 0):
                vol3_by_tk[tk] = ("T5·Vol↑", int(row["age"]))
            elif int(row.get("sig_t12", 0) or 0):
                vol3_by_tk[tk] = ("T12·Vol↑", int(row["age"]))

    info = {}
    for _, r in df.iterrows():
        tk = str(r["ticker"])
        if tk in info:                      # keep the most-recent match per ticker
            continue
        try:
            rsi = float(r["rsi_14"]); cci = float(r["cci_20"])
            vr = float(r["volume"]) / float(r["avg_vol_20d"]) if r["avg_vol_20d"] else 0.0
            red = float(r["close"]) <= float(r["open"])
            _c20 = r["c20"]
            chg20 = (float(r["close"]) / float(_c20) - 1) * 100 if _c20 and float(_c20) > 0 else None
        except Exception:
            continue
        # CORE (required): L34/L46 + RSI<30 + CCI<-100 (knife-guard alignment) AND not a
        # catastrophic crash. The 20-bar drawdown matters: validated bounce sweet-spot is a
        # -45..-10% flush (median fwd_10d excess +1.12, 6/6 yrs); a >-60% collapse is a falling
        # knife / likely delisting (-4.65, 0/6) — excluded; -45..-60% is the weakening edge.
        # CORE match — "recipe B", the winner of the 12-mo track-record deep-dive +
        # A/B/stability bake-off (capit_track.csv, next-open/hold-20 path-sim):
        #   RSI floored at 15 (RSI<15 = 14% catastrophe knife);
        #   FRI64-coil + absorption EXCLUDED (fwd-proxy artifacts: -0.76 / -1.59 mean;
        #     BLUE-only is fine +2.90, kept);
        #   SHALLOW-DIP guard chg20 > -25 — the decisive filter: avoiding the deeper
        #     flushes dodges falling knives in downtrend regimes. B was the ONLY variant
        #     positive in BOTH halves of the year (recent H2 +1.23 while the deeper E2/A
        #     went -3.3/-2.2), highest win (57%), HALF the catastrophe (2.6% vs 5.3%).
        # + knife-band exclusions (track-record deep-dive, stability-checked both halves):
        # drop new-listings (no 20-bar drawdown → median -0.10, 49% win, 9% cat) and the
        # $1-2 price knife (median -0.85, 48% win, 17% cat — robust across close/entry
        # metrics). The sub-$1 GEM (+17..+39 mean, big moonshot rate) is kept. NB: a mid
        # price knife also shows up but its exact band drifts ($5-8 vs $7-10 by metric) =
        # not robust → NOT filtered, to avoid overfitting.
        px = float(r["close"]) if r["close"] else 0.0
        match = (str(r["l_sig"]) in ("L34", "L46") and 15 <= rsi < 30 and cci < -100
                 and chg20 is not None and chg20 > -25
                 and not int(r["fri64"] or 0) and not int(r["absb"] or 0)
                 and not (1 <= px < 2))
        if not match:
            continue
        atoms = [str(r["l_sig"]), f"RSI{int(rsi)}", f"CCI{int(cci)}"]; score = 45
        # 20-bar drawdown context — the validated bounce sweet-spot
        if chg20 is not None and -45 <= chg20 <= -10:
            atoms.append(f"flush{chg20:.0f}%"); score += 15
        if red: atoms.append("red"); score += 15                         # red flush > green (validated +)
        if 1.5 <= vr < 5: atoms.append(f"vol{vr:.1f}x"); score += 15      # ~2x
        elif vr >= 7:     atoms.append(f"⚠blowoff{vr:.0f}x"); score -= 15  # blow-off, penalise
        if int(r["blue"] or 0): atoms.append("BLUE"); score += 12         # BLUE-only coil (validated +2.90)
        if rsi < 20:      atoms.append("deep"); score += 5
        # vol3 confirmation: T5 or T12 + 3-bar rising vol + RSI drop 2-10pt in same lookback
        if tk in vol3_by_tk:
            vsig, vage = vol3_by_tk[tk]
            atoms.append(vsig); score += 10
        info[tk] = (max(0, min(score, 100)), atoms, int(r["age"]))
    for r in results:
        sc, at, age = info.get(r.get("ticker"), (0, [], None))
        r["cap_match"] = age is not None
        r["cap_score"] = int(sc); r["cap_atoms"] = at; r["cap_age"] = age
        # Validated EXIT (gap-aware path-sim, 5/6 yrs): a capitulation bounce is held, NOT
        # stopped — a tight stop cuts it before the bounce (hold-20 +4.6% vs -15%stop +1.5%).
        if age is not None:
            r["cap_exit"] = "hold ~15-20d · no stop · sit ~-7% MAE"
    return results


def _enrich_vol3rise(results: list, universe: str, lookback_n: int = 3) -> list:
    """3-bar rising volume + T5/T9/T12 enrichment (path-sim validated).
    T5 + vol↑↑↑ + RSI drop 2-10pt  → vol3t5  (exp +0.58%, SP500 med +0.64%)
    T9 + vol↑↑↑ + RSI 25-40        → vol3t9  (RSI30-35: exp +1.43%)
    T12 + vol↑↑↑ + RSI drop 2-10pt → vol3t12 (tier: premium=RSI30-35+2bar↓, hi-rsi, hi-2bar, base)
    RSI drop sweet spot: 2-10pt (bigger=panic, smaller=noise)."""
    if not results:
        return results
    tickers = [r.get("ticker") for r in results if r.get("ticker")]
    if not tickers:
        return results
    try:
        from ai_journal.db import get_analytics_conn
        a = get_analytics_conn()
        try:
            ph = ",".join("?" * len(tickers))
            lookback = max(int(lookback_n), 1)
            df = a.execute(f"""
                WITH ranked AS (
                  SELECT ticker, universe, date,
                         sig_t5, sig_t9, sig_t12, rsi_14, volume,
                         LAG(volume,  1) OVER (PARTITION BY ticker, universe ORDER BY date DESC) AS v1,
                         LAG(volume,  2) OVER (PARTITION BY ticker, universe ORDER BY date DESC) AS v2,
                         LAG(rsi_14,  1) OVER (PARTITION BY ticker, universe ORDER BY date DESC) AS rsi_m1,
                         LAG(rsi_14,  2) OVER (PARTITION BY ticker, universe ORDER BY date DESC) AS rsi_m2,
                         ROW_NUMBER() OVER (PARTITION BY ticker, universe ORDER BY date DESC) AS rn
                  FROM bars WHERE universe = ? AND ticker IN ({ph})
                ),
                base AS (
                  SELECT *,
                    rn - 1 AS age,
                    CASE WHEN v1 IS NOT NULL AND v2 IS NOT NULL
                              AND volume > v1 AND v1 > v2 THEN 1 ELSE 0 END AS vol3,
                    COALESCE(rsi_m1 - rsi_14, 0)                            AS rsi_drop,
                    CASE WHEN rsi_m1 IS NOT NULL AND rsi_m2 IS NOT NULL
                              AND rsi_14 < rsi_m1 AND rsi_m1 < rsi_m2
                         THEN 1 ELSE 0 END                                  AS rsi_2bar
                  FROM ranked WHERE rn - 1 < {lookback}
                ),
                t5m AS (
                  SELECT ticker, universe,
                         MIN(age)                           AS age,
                         ARG_MIN(rsi_14,   age)             AS rsi,
                         ARG_MIN(ROUND(rsi_drop, 1), age)   AS drop_pt
                  FROM base
                  WHERE sig_t5 > 0 AND vol3 = 1
                    AND rsi_drop BETWEEN 2 AND 10
                  GROUP BY ticker, universe
                ),
                t9m AS (
                  SELECT ticker, universe,
                         MIN(age)                           AS age,
                         ARG_MIN(rsi_14, age)               AS rsi,
                         ARG_MIN(CASE WHEN rsi_14 BETWEEN 30 AND 35
                                      THEN 'premium' ELSE 'base' END, age) AS tier
                  FROM base
                  WHERE sig_t9 > 0 AND vol3 = 1
                    AND rsi_14 BETWEEN 25 AND 40
                  GROUP BY ticker, universe
                ),
                t12m AS (
                  SELECT ticker, universe,
                         MIN(age)    AS age,
                         ARG_MIN(rsi_14, age) AS rsi,
                         ARG_MIN(
                           CASE
                             WHEN rsi_14 BETWEEN 30 AND 35 AND rsi_2bar = 1 THEN 'premium'
                             WHEN rsi_14 BETWEEN 30 AND 35                   THEN 'hi-rsi'
                             WHEN rsi_2bar = 1                               THEN 'hi-2bar'
                             ELSE 'base'
                           END, age)  AS tier
                  FROM base
                  WHERE sig_t12 > 0 AND vol3 = 1
                    AND rsi_drop BETWEEN 2 AND 10
                  GROUP BY ticker, universe
                )
                SELECT
                  COALESCE(t5m.ticker,  t9m.ticker,  t12m.ticker)  AS ticker,
                  COALESCE(t5m.universe,t9m.universe,t12m.universe) AS universe,
                  t5m.age   AS t5_age,  t5m.rsi  AS t5_rsi,  t5m.drop_pt AS t5_drop,
                  t9m.age   AS t9_age,  t9m.rsi  AS t9_rsi,  t9m.tier    AS t9_tier,
                  t12m.age  AS t12_age, t12m.rsi AS t12_rsi, t12m.tier   AS t12_tier
                FROM t5m
                FULL OUTER JOIN t9m  USING (ticker, universe)
                FULL OUTER JOIN t12m USING (ticker, universe)
            """, [universe, *tickers]).fetchdf()
        finally:
            a.close()
    except Exception as exc:
        log.warning("vol3rise enrich failed: %s", exc)
        return results

    import pandas as _pd
    info = {}
    for row in df.itertuples(index=False):
        entry = {}
        for sig, age_col, rsi_col, extra_col, extra_key in [
            ("t5",  "t5_age",  "t5_rsi",  "t5_drop",  "drop"),
            ("t9",  "t9_age",  "t9_rsi",  "t9_tier",  "tier"),
            ("t12", "t12_age", "t12_rsi", "t12_tier", "tier"),
        ]:
            age = getattr(row, age_col, None)
            if age is None or (hasattr(_pd, "isna") and _pd.isna(age)):
                entry[f"vol3{sig}_match"] = False
                entry[f"vol3{sig}_age"]   = None
            else:
                extra_val = getattr(row, extra_col, None)
                entry[f"vol3{sig}_match"] = True
                entry[f"vol3{sig}_age"]   = int(age)
                entry[f"vol3{sig}_rsi"]   = round(float(getattr(row, rsi_col) or 0), 1)
                entry[f"vol3{sig}_{extra_key}"] = str(extra_val or "") if extra_key == "tier" else round(float(extra_val or 0), 1)
        info[str(row.ticker)] = entry

    for r in results:
        d = info.get(r.get("ticker"))
        if d:
            r.update(d)
        else:
            for sig in ("t5", "t9", "t12"):
                r[f"vol3{sig}_match"] = False
                r[f"vol3{sig}_age"]   = None
    return results


def _enrich_momentum(results: list, universe: str, lookback_n: int = 3) -> list:
    """Attach the MOMENTUM Zone-Dense long flags (additive, read-only). The mirror of
    capitulation (L_LINE_DISCOVERIES.md): instead of buying an oversold flush, this buys
    the COMPRESSION inside an uptrend — a DENSE L34/L46 accumulation churn (>=6 of them in
    the last 10 bars) + RSI in the markup band (40-65) + squeeze & load (the coil) + price
    flat-or-rising over the window. median fwd_10d EXCESS +1.15 (5/6 yrs). Density-only or
    chasing strength (L3 markup, price already +10%) does NOT work — the edge is the coil,
    not the breakout. Sets mom_match/score/atoms/age (bars ago, 0 = latest)."""
    if not results:
        return results
    tickers = [r.get("ticker") for r in results if r.get("ticker")]
    if not tickers:
        return results
    try:
        from ai_journal.db import get_analytics_conn
        a = get_analytics_conn()
        try:
            ph = ",".join("?" * len(tickers))
            df = a.execute(f"""
                WITH r AS (
                  SELECT ticker, date, l_sig, rsi_14, sq, load, sig_best, close,
                         SUM(CASE WHEN l_sig IN ('L34','L46') THEN 1 ELSE 0 END) OVER (
                           PARTITION BY ticker ORDER BY date ROWS BETWEEN 10 PRECEDING AND 1 PRECEDING) AS d10,
                         lag(close, 10) OVER (PARTITION BY ticker ORDER BY date) AS c10,
                         row_number() OVER (PARTITION BY ticker ORDER BY date DESC) - 1 AS age
                  FROM bars WHERE universe=? AND ticker IN ({ph}))
                SELECT ticker, l_sig, rsi_14, sq, load, sig_best, close, d10, c10, age
                FROM r WHERE age < {int(lookback_n)} ORDER BY ticker, age
            """, [universe, *tickers]).fetchdf()
        finally:
            a.close()
    except Exception as exc:
        log.warning("momentum enrich failed: %s", exc)
        return results
    info = {}
    for _, r in df.iterrows():
        tk = str(r["ticker"])
        if tk in info:
            continue
        try:
            rsi = float(r["rsi_14"]); d10 = float(r["d10"] or 0)
            chg10 = (float(r["close"]) / float(r["c10"]) - 1) * 100 if r["c10"] else None
        except Exception:
            continue
        # CORE: dense L34/L46 churn + markup RSI + squeeze & load coil + price flat/rising.
        # chg10 is CAPPED at +25%: the validated edge (median fwd_10d excess +1.21, 5/6 yrs)
        # lives entirely in chg10 0..30% — above +80% there are ZERO historical examples, so an
        # uncapped `chg10>=0` let post-blow-off pumps leak in (e.g. ICCM +1065%, a $0.23→$5→$2.68
        # pump-and-dump that the markup recipe was never meant to catch). The cap is the blow-off
        # guard — buy the coil, not the chase. See L_LINE_DISCOVERIES.md / momentum_zone_dense.py.
        match = (str(r["l_sig"]) in ("L34", "L46") and d10 >= 6 and 40 <= rsi < 65
                 and int(r["sq"] or 0) and int(r["load"] or 0)
                 and chg10 is not None and 0 <= chg10 <= 25)
        if not match:
            continue
        atoms = [str(r["l_sig"]), f"dense{int(d10)}", f"RSI{int(rsi)}", "SQ", "LOAD"]; score = 60
        if rsi < 50: atoms.append("early"); score += 12        # early markup > late
        if chg10 < 10: atoms.append("pre-run"); score += 8     # not yet chased
        if int(r["sig_best"] or 0): atoms.append("BEST"); score += 8
        info[tk] = (max(0, min(score, 100)), atoms, int(r["age"]))
    for r in results:
        sc, at, age = info.get(r.get("ticker"), (0, [], None))
        r["mom_match"] = age is not None
        r["mom_score"] = int(sc); r["mom_atoms"] = at; r["mom_age"] = age
    return results


@app.get("/api/turbo-scan")
def api_turbo_scan(
    limit: int = 10000,
    min_score: float = 0,
    direction: str = "bull",
    tf: str = "1d",
    universe: str = "sp500",
    price_min: float = 0,
    price_max: float = 1e9,
    rsi_min: float = 0,
    rsi_max: float = 100,
    cci_min: float = -9999,
    cci_max: float = 9999,
    vol_min: float = 0,
    vol_max: float = 0,
    # ── 260523 filter params (all optional) ─────────────────────────────────
    ad_fresh: Optional[bool] = None,
    ad_cluster: Optional[bool] = None,
    wyc_phase: Optional[str] = None,
    wyc_spring: Optional[bool] = None,
    wyc_sos: Optional[bool] = None,
    wyc_acc_tr: Optional[bool] = None,
    # ── 260523 v3.1 swing filter ──────────────────────────────────────────
    swing_type: Optional[str] = None,   # "HH" | "LH" | "HL" | "LL" | "pivot"
    # ── 260523 v3.5 PREBREAK + WYC additional filters ─────────────────────
    prebreak_prime: Optional[bool] = None,
    prebreak_ready: Optional[bool] = None,
    prebreak_watch: Optional[bool] = None,
    pb_lvbo: Optional[bool] = None,
    pb_stop_cause: Optional[bool] = None,
    pb_wvf_confirm: Optional[bool] = None,
    pb_macro_penalty: Optional[bool] = None,
    wyc_in_tr: Optional[bool] = None,
    wyc_sow: Optional[bool] = None,
):
    try:
        from turbo_engine import get_turbo_results, get_last_turbo_scan_time
        results   = get_turbo_results(limit=limit, min_score=min_score, direction=direction,
                                      tf=tf, universe=universe,
                                      price_min=price_min, price_max=price_max,
                                      rsi_min=rsi_min, rsi_max=rsi_max,
                                      cci_min=cci_min, cci_max=cci_max,
                                      vol_min=vol_min, vol_max=vol_max)
        last_time = get_last_turbo_scan_time(tf=tf, universe=universe)

        # Enrich split-universe rows with lifecycle metadata + cross-filter to live universe
        meta: dict = {}
        if universe == "split":
            try:
                from split_universe import split_service, normalize_split_symbol
                sresult = split_service.get_split_universe_result()
                smeta   = {r["ticker"]: r for r in sresult.rows}
                live_tickers = frozenset(sresult.tickers)

                # Cross-filter: only show tickers in the current live split universe
                results = [r for r in results
                           if normalize_split_symbol(r.get("ticker", "")) in live_tickers]

                for r in results:
                    s = smeta.get(normalize_split_symbol(r.get("ticker", "")))
                    if s:
                        r["split_date"]            = s["split_date"]
                        r["split_ratio"]           = s["ratio_str"]
                        r["split_status"]          = s.get("split_status", "")
                        r["split_days_offset"]     = s.get("days_offset", 0)
                        r["split_phase"]           = s.get("phase", "")
                        r["split_wave"]            = s.get("wave", "")
                        r["split_watch_until"]     = s.get("watch_until", "")
                        r["split_next_wave_label"] = s.get("next_wave_label", "")
                        r["split_next_wave_start"] = s.get("next_wave_start_date", "")
                        r["split_next_wave_end"]   = s.get("next_wave_end_date", "")
                        r["split_heat_score"]      = s.get("heat_score", 0)
                        r["split_notes"]           = s.get("notes", "")
                        r["split_watch_days"]      = s.get("watch_days", 60)
                meta["split_count"]      = len(live_tickers)
                meta["split_source"]     = sresult.source
                meta["split_cache_key"]  = sresult.cache_key
                meta["split_generated_at"] = sresult.generated_at
            except Exception as exc:
                log.warning("split metadata enrich failed: %s", exc)

        # Enrich all rows with profile playbook fields (additive context only,
        # does not modify canonical scoring columns)
        try:
            from profile_playbook import enrich_row_with_profile
            results = [enrich_row_with_profile(r, universe) for r in results]
        except Exception as exc:
            log.warning("profile playbook enrichment failed: %s", exc)

        # Enrich with BETA Score — needs canonical fields, so we compute them
        # on the fly from the existing signal flags in each turbo row.
        try:
            from beta_engine import calc_beta_score as _calc_beta
            for r in results:
                try:
                    canon = compute_canonical_score(r, universe)
                    # Synthesise VOL string from vol_spike flags
                    if r.get("vol_spike_20x"):   _vol = "20x"
                    elif r.get("vol_spike_10x"): _vol = "10x"
                    elif r.get("vol_spike_5x"):  _vol = "5x"
                    else:                         _vol = ""
                    _beta_row = dict(r,
                        ROCKET_SCORE=canon["ROCKET_SCORE"],
                        CLEAN_ENTRY_SCORE=canon["CLEAN_ENTRY_SCORE"],
                        FINAL_REGIME=canon["FINAL_REGIME"],
                        VOL=_vol,
                    )
                    _b = _calc_beta(_beta_row, [], universe)
                    r["beta_score"]    = _b["beta_score"]
                    r["beta_raw"]      = _b["beta_raw"]
                    r["beta_setup"]    = _b["beta_setup"]
                    r["beta_momentum"] = _b["beta_momentum"]
                    r["beta_excess"]   = _b["beta_excess"]
                    r["beta_zone"]     = _b["beta_zone"]
                    r["beta_auto_buy"] = _b["beta_auto_buy"]
                except Exception:
                    r["beta_score"] = 0
                    r["beta_zone"] = ""
                    r["beta_auto_buy"] = False
        except Exception as exc:
            log.warning("beta score enrichment failed: %s", exc)

        # ── 260523 enrichment + filter (AD-FRESH / AD-CLUSTER / WYC / SWING / PREBREAK) ──
        results = _enrich_with_260523(results, universe, tf)
        # Detect stale stock_stat (missing v3.5 columns) BEFORE filtering, so
        # we can warn the UI rather than silently returning 0 rows.
        warnings_260523 = _diagnose_260523_columns(
            results,
            requested={
                "ad_fresh": ad_fresh, "ad_cluster": ad_cluster,
                "wyc_phase": wyc_phase, "wyc_spring": wyc_spring,
                "wyc_sos": wyc_sos, "wyc_acc_tr": wyc_acc_tr,
                "swing_type": swing_type,
                "prebreak_prime": prebreak_prime, "prebreak_ready": prebreak_ready,
                "prebreak_watch": prebreak_watch,
                "pb_lvbo": pb_lvbo, "pb_stop_cause": pb_stop_cause,
                "pb_wvf_confirm": pb_wvf_confirm, "pb_macro_penalty": pb_macro_penalty,
                "wyc_in_tr": wyc_in_tr, "wyc_sow": wyc_sow,
            },
        )
        results = _apply_260523_filters(
            results,
            ad_fresh=ad_fresh, ad_cluster=ad_cluster,
            wyc_phase=wyc_phase, wyc_spring=wyc_spring,
            wyc_sos=wyc_sos, wyc_acc_tr=wyc_acc_tr,
            swing_type=swing_type,
            prebreak_prime=prebreak_prime, prebreak_ready=prebreak_ready,
            prebreak_watch=prebreak_watch,
            pb_lvbo=pb_lvbo, pb_stop_cause=pb_stop_cause,
            pb_wvf_confirm=pb_wvf_confirm, pb_macro_penalty=pb_macro_penalty,
            wyc_in_tr=wyc_in_tr, wyc_sow=wyc_sow,
        )

        resp = {"results": results, "last_scan": last_time, "meta": meta}
        if warnings_260523:
            resp["warnings_260523"] = warnings_260523
        return resp
    except Exception as exc:
        log.exception("turbo-scan error")
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/split-universe/audit")
def api_split_universe_audit(
    force_refresh: bool = False,
    tf: str = "1d",
):
    """Three-way audit: shared split universe vs stock_stat vs TZ Intelligence.

    Sources compared:
      A. shared  — split_universe_latest.csv (written at generation time);
                   falls back to live split_service if the file is missing.
      B. stock_stat — unique tickers in the WLNBB/TZ stock_stat CSV.
      C. intelligence — after the scanner fix, equal to stock_stat (no live
                   cross-filter; NO_EDGE tickers are returned, not dropped).

    Expected after fix:
      shared_count == stock_stat_count == intelligence_count
      all difference lists == []
      is_consistent == true
    """
    try:
        from split_universe import (
            split_service, normalize_split_symbol, SPLIT_UNIVERSE_CSV_PATH,
        )
        from tz_intelligence.scanner import _stat_path
        import csv as _csv_mod

        # ── A: shared split universe ──────────────────────────────────────────
        canonical_csv = SPLIT_UNIVERSE_CSV_PATH
        canonical_tickers: set = set()
        canonical_exists = os.path.exists(canonical_csv)
        canonical_generated_at = ""

        if canonical_exists:
            with open(canonical_csv, newline="", encoding="utf-8") as f:
                for row in _csv_mod.DictReader(f):
                    t = normalize_split_symbol(row.get("ticker", ""))
                    if t:
                        canonical_tickers.add(t)
                    if not canonical_generated_at:
                        canonical_generated_at = row.get("generated_at", "")

        # Always also fetch live result (for debug metadata + fallback)
        sresult = split_service.get_split_universe_result(force_refresh=force_refresh)
        live_set = frozenset(sresult.tickers)

        # Use canonical CSV if present, else fall back to live service
        shared_set = frozenset(canonical_tickers) if canonical_tickers else live_set

        # ── B: stock_stat unique tickers ──────────────────────────────────────
        stat_path = _stat_path("split", tf)
        stock_stat_tickers: set = set()
        csv_total_rows = 0
        if os.path.exists(stat_path):
            with open(stat_path, newline="", encoding="utf-8") as f:
                for row in _csv_mod.DictReader(f):
                    csv_total_rows += 1
                    t = normalize_split_symbol(row.get("ticker", ""))
                    if t:
                        stock_stat_tickers.add(t)

        # ── C: intelligence tickers ───────────────────────────────────────────
        # After the scanner fix: no live cross-filter and NO_EDGE tickers are
        # preserved, so the intelligence ticker set equals the stock_stat set.
        intelligence_tickers = set(stock_stat_tickers)

        # ── Differences ───────────────────────────────────────────────────────
        shared_not_in_stock_stat      = sorted(shared_set - stock_stat_tickers)
        stock_stat_not_in_shared      = sorted(stock_stat_tickers - shared_set)
        stock_stat_not_in_intelligence = sorted(stock_stat_tickers - intelligence_tickers)
        intelligence_not_in_stock_stat = sorted(intelligence_tickers - stock_stat_tickers)
        shared_not_in_intelligence    = sorted(shared_set - intelligence_tickers)
        intelligence_not_in_shared    = sorted(intelligence_tickers - shared_set)

        is_consistent = not any([
            shared_not_in_stock_stat,
            stock_stat_not_in_shared,
            stock_stat_not_in_intelligence,
            intelligence_not_in_stock_stat,
        ])

        return {
            # counts
            "shared_count":        len(shared_set),
            "stock_stat_count":    len(stock_stat_tickers),
            "intelligence_count":  len(intelligence_tickers),
            # difference lists
            "shared_not_in_stock_stat":       shared_not_in_stock_stat,
            "stock_stat_not_in_shared":       stock_stat_not_in_shared,
            "stock_stat_not_in_intelligence": stock_stat_not_in_intelligence,
            "intelligence_not_in_stock_stat": intelligence_not_in_stock_stat,
            "shared_not_in_intelligence":     shared_not_in_intelligence,
            "intelligence_not_in_shared":     intelligence_not_in_shared,
            # verdict
            "is_consistent":  is_consistent,
            # legacy fields (for UI backward-compat)
            "counts": {
                "live_split_universe":         len(live_set),
                "shared":                      len(shared_set),
                "stock_stat":                  len(stock_stat_tickers),
                "intelligence":                len(intelligence_tickers),
                "only_in_turbo":               len(shared_not_in_stock_stat),
                "only_in_wlnbb":               len(stock_stat_not_in_shared),
                "wlnbb_csv_total_rows":        csv_total_rows,
                "wlnbb_csv_unique_tickers":    len(stock_stat_tickers),
            },
            "debug": {
                "total_events":                sresult.total_events,
                "reverse_split_events":        sresult.reverse_split_events,
                "stock_like_events":           sresult.stock_like_events,
                "filtered_non_stock":          sresult.filtered_non_stock,
                "missing_symbol":              sresult.missing_symbol,
                "duplicate_symbols_removed":   sresult.duplicate_symbols_removed,
                "ratio_parse_failed_count":    sresult.ratio_parse_failed_count,
                "date_mode":                   sresult.date_mode,
                "start_date":                  sresult.start_date,
                "end_date":                    sresult.end_date,
                "source":                      sresult.source,
                "cache_key":                   sresult.cache_key,
                "generated_at":                sresult.generated_at,
                "canonical_csv_path":          canonical_csv,
                "canonical_csv_exists":        canonical_exists,
                "canonical_csv_generated_at":  canonical_generated_at,
                "stock_stat_csv_path":         stat_path,
                "stock_stat_csv_exists":       os.path.exists(stat_path),
                "excluded_examples":           sresult.excluded_examples[:10],
            },
        }
    except Exception as exc:
        log.exception("split-universe audit error")
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/turbo-scan/trigger")
def api_turbo_scan_trigger(
    background_tasks: BackgroundTasks,
    tf: str = "1d",
    universe: str = "sp500",
    lookback_n: int = 5,
    partial_day: bool = False,
    min_volume: float = 0,
    min_store_score: float = 5,
):
    from turbo_engine import run_turbo_scan, get_turbo_progress
    if get_turbo_progress().get("running"):
        raise HTTPException(status_code=409, detail="Scan already running")
    background_tasks.add_task(run_turbo_scan, tf, universe, 8, lookback_n, partial_day, min_volume, False, min_store_score)
    return {"status": "turbo scan started", "tf": tf, "universe": universe, "lookback_n": lookback_n, "partial_day": partial_day, "min_volume": min_volume, "min_store_score": min_store_score}


@app.get("/api/turbo-scan/status")
def api_turbo_scan_status():
    from turbo_engine import get_turbo_progress
    return get_turbo_progress()


@app.post("/api/turbo-scan/reset")
def api_turbo_scan_reset():
    import time as _t
    from turbo_engine import _turbo_state
    _turbo_state["running"] = False
    _turbo_state["completed_at"] = _t.time()
    _turbo_state["error"] = "Manually stopped"
    return {"status": "stopped"}


@app.get("/api/br-scan")
def api_br_scan(limit: int = 300, min_br: float = 0, entry: str = "all", tf: str = "1d"):
    from br_engine import get_br_results, get_last_br_scan_time
    results   = get_br_results(limit=limit, min_br=min_br, entry_filter=entry, tf=tf)
    last_time = get_last_br_scan_time(tf=tf)
    return {"results": results, "last_scan": last_time}


@app.post("/api/br-scan/trigger")
def api_br_scan_trigger(background_tasks: BackgroundTasks, tf: str = "1d"):
    from br_engine import run_br_scan, get_br_scan_progress
    if get_br_scan_progress().get("running"):
        raise HTTPException(status_code=409, detail="BR scan already running")
    background_tasks.add_task(run_br_scan, tf)
    return {"status": "br scan started"}


@app.get("/api/br-scan/status")
def api_br_scan_status():
    from br_engine import get_br_scan_progress
    return get_br_scan_progress()


@app.get("/api/settings")
def api_get_settings():
    return load_settings()


@app.post("/api/settings")
def api_save_settings(body: dict):
    save_settings(body)
    return {"status": "ok"}


@app.get("/api/config")
def api_config():
    from data_polygon import polygon_available
    return {"massive_api_ready": polygon_available()}


@app.get("/api/turbo-analyze/{ticker}")
def api_turbo_analyze(ticker: str, tf: str = "1d"):
    from turbo_engine import _scan_turbo_ticker
    result = _scan_turbo_ticker(ticker.upper(), tf)
    if result is None:
        raise HTTPException(status_code=404, detail="Not Found")
    return result


@app.get("/api/signal-stats/{ticker}")
def api_signal_stats(
    ticker: str,
    tf: str = "1d",
    signals: str = "",
    combo: bool = False,
    min_n: int = 3,
):
    from signal_stats_engine import run_signal_stats, SIGNAL_LABELS
    sig_list = [s.strip() for s in signals.split(",") if s.strip()]
    if not sig_list:
        sig_list = list(SIGNAL_LABELS.keys())
    return run_signal_stats(ticker.upper(), tf, sig_list, combo=combo, min_n=min_n)


# ── Pooled signal stats (SP500 aggregate) ─────────────────────────────────────
_SS_POOLED: dict = {}  # key: f"{universe}_{tf}"

# ── Stock Stat scan state ─────────────────────────────────────────────────────
_stock_stat_state: dict = {
    "running": False, "done": 0, "total": 0,
    "error": None, "output_path": None, "output_size": 0,
    "tf": None, "universe": None, "elapsed": 0.0,
}


def _ss_pooled_worker(universe: str, tf: str, signals: list, max_tickers: int = 500):
    import threading
    key = f"{universe}_{tf}"
    _SS_POOLED[key] = {"status": "running", "done": 0, "total": 0, "results": {}, "error": None}
    try:
        from scanner import get_universe_tickers
        from signal_stats_engine import run_signal_stats, SIGNAL_LABELS
        tickers = get_universe_tickers(universe)[:max_tickers]
        _SS_POOLED[key]["total"] = len(tickers)
        if not signals:
            signals = list(SIGNAL_LABELS.keys())

        # Aggregation: signal -> list of per-ticker stat dicts
        agg: dict = {s: [] for s in signals}

        from concurrent.futures import ThreadPoolExecutor, as_completed

        def _one(t):
            try:
                return run_signal_stats(t, tf, signals, combo=False, min_n=1)
            except Exception:
                return None

        with ThreadPoolExecutor(max_workers=6) as ex:
            futs = {ex.submit(_one, t): t for t in tickers}
            for fut in as_completed(futs):
                res = fut.result()
                if res and "results" in res:
                    for s, st in res["results"].items():
                        if s in agg and st.get("n", 0) > 0:
                            agg[s].append(st)
                _SS_POOLED[key]["done"] += 1

        # Weighted-average aggregation
        pooled = {}
        for sig, stats_list in agg.items():
            if not stats_list:
                continue
            total_n = sum(s["n"] for s in stats_list)
            if total_n < 5:
                continue
            def _wavg(field):
                return sum(s.get(field, 0) * s["n"] for s in stats_list) / total_n
            pooled[sig] = {
                "n":          total_n,
                "tickers":    len(stats_list),
                "bull_rate":  round(_wavg("bull_rate"), 3),
                "avg_1bar":   round(_wavg("avg_1bar"), 2),
                "avg_3bar":   round(_wavg("avg_3bar"), 2),
                "avg_5bar":   round(_wavg("avg_5bar"), 2),
                "mae_3":      round(_wavg("mae_3"), 2),
                "false_rate": round(_wavg("false_rate"), 3),
            }

        _SS_POOLED[key].update({
            "status":   "done",
            "results":  pooled,
            "labels":   {k: SIGNAL_LABELS.get(k, k) for k in pooled},
            "universe": universe,
            "tf":       tf,
        })
    except Exception as exc:
        _SS_POOLED[key].update({"status": "error", "error": str(exc)})


@app.post("/api/signal-stats/pooled/build")
def api_ss_pooled_build(
    background_tasks: BackgroundTasks,
    tf: str = "1d",
    universe: str = "sp500",
    signals: str = "",
    max_tickers: int = 500,
):
    key = f"{universe}_{tf}"
    if _SS_POOLED.get(key, {}).get("status") == "running":
        raise HTTPException(status_code=409, detail="Build already running")
    sig_list = [s.strip() for s in signals.split(",") if s.strip()]
    background_tasks.add_task(_ss_pooled_worker, universe, tf, sig_list, max_tickers)
    return {"ok": True, "universe": universe, "tf": tf}


@app.get("/api/signal-stats/pooled/status")
def api_ss_pooled_status(tf: str = "1d", universe: str = "sp500"):
    key = f"{universe}_{tf}"
    return _SS_POOLED.get(key, {"status": "idle"})


@app.get("/api/signal-correlation")
def api_signal_correlation(tf: str = "1d", universe: str = "sp500", min_pct: int = 15):
    from turbo_engine import get_turbo_results, _TURBO_COLS, _init_db, _db
    import numpy as np

    # Try requested universe first; fall back to latest scan for this tf regardless of universe
    rows = get_turbo_results(limit=5000, min_score=0, direction="all", tf=tf, universe=universe)
    if not rows:
        _init_db()
        con = _db()
        try:
            row = con.execute(
                "SELECT id, universe FROM turbo_scan_runs WHERE tf=? ORDER BY id DESC LIMIT 1", (tf,)
            ).fetchone()
        finally:
            con.close()
        if row:
            rows = get_turbo_results(limit=5000, min_score=0, direction="all", tf=tf, universe=row["universe"])

    if not rows:
        return {"n_tickers": 0, "signal_counts": {}, "pairs": []}

    # Boolean signal columns only
    bool_cols = [c for c in _TURBO_COLS if c not in {
        "turbo_score", "turbo_score_n3", "turbo_score_n5", "turbo_score_n10",
        "rsi", "cci", "avg_vol", "tz_sig", "vol_bucket", "sig_ages", "data_source", "tz_state",
        "any_f",  # derived aggregate (any F1-F11) — always redundant with individual F signals
    }]

    n = len(rows)
    mat = {c: np.array([int(bool(r.get(c, 0))) for r in rows], dtype=np.int8) for c in bool_cols}
    counts = {c: int(mat[c].sum()) for c in bool_cols}

    pairs = []
    cols_with_signals = [c for c in bool_cols if counts[c] > 0]
    for i, a in enumerate(cols_with_signals):
        for b in cols_with_signals[i+1:]:
            both = int((mat[a] & mat[b]).sum())
            if both == 0:
                continue
            ca, cb = counts[a], counts[b]
            pct_a = round(both / ca * 100) if ca else 0
            pct_b = round(both / cb * 100) if cb else 0
            max_pct = max(pct_a, pct_b)
            if max_pct >= min_pct:
                pairs.append({"sig_a": a, "sig_b": b, "both": both,
                               "a_count": ca, "b_count": cb,
                               "pct_a": pct_a, "pct_b": pct_b, "max_pct": max_pct})

    pairs.sort(key=lambda x: -x["max_pct"])

    # Compute top-C signal for each A-B pair (ABC chain)
    for p in pairs:
        ab_mask = mat[p["sig_a"]] & mat[p["sig_b"]]
        ab_n = p["both"]
        best_c, best_pct = None, 0
        for c in cols_with_signals:
            if c == p["sig_a"] or c == p["sig_b"]:
                continue
            cnt = int((ab_mask & mat[c]).sum())
            if cnt > 0:
                pct = round(cnt / ab_n * 100)
                if pct > best_pct:
                    best_pct, best_c = pct, c
        p["top_c"] = best_c
        p["pct_c"] = best_pct

    return {"n_tickers": n, "signal_counts": counts, "pairs": pairs}


@app.get("/api/admin/scan-history")
def api_admin_scan_history():
    from turbo_engine import _db, _init_db
    _init_db()
    con = _db()
    try:
        rows = con.execute("""
            SELECT id, tf, universe, started_at, completed_at, result_count
            FROM turbo_scan_runs ORDER BY id DESC LIMIT 20
        """).fetchall()
        return [{"id": r["id"], "tf": r["tf"], "universe": r["universe"],
                 "started_at": r["started_at"], "completed_at": r["completed_at"],
                 "result_count": r["result_count"]}
                for r in rows]
    finally:
        con.close()


# ── DB pruning endpoints (260523 Phase 1) ────────────────────────────────────

@app.get("/api/admin/db-stats")
def api_admin_db_stats():
    """Per-table row count, oldest/newest dates, exists flag."""
    from db_pruner import list_db_stats
    return {"tables": list_db_stats()}


@app.get("/api/admin/scan-state")
def api_admin_scan_state():
    """Last incremental scan timestamp per (universe, tf, nasdaq_batch).
    Used by the UI to show 'last scan: 2026-05-23' hints + decide whether
    'today only' mode is safe (gap >max_gap_days falls back to full)."""
    from scan_state import list_all
    return {"scans": list_all()}


@app.post("/api/admin/db-prune")
def api_admin_db_prune(
    table: str,
    older_than_days: int = 30,
    dry_run: bool = True,
    allow_protected: bool = False,
):
    """Delete rows from a single prunable table older than N days.
    Defaults to dry_run=true. Set dry_run=false to actually delete."""
    from db_pruner import prune_table
    result = prune_table(
        table=table, older_than_days=older_than_days,
        dry_run=dry_run, allow_protected=allow_protected,
    )
    if not result.get("ok"):
        raise HTTPException(status_code=400, detail=result.get("error", "prune failed"))
    return result


@app.post("/api/admin/db-prune-all")
def api_admin_db_prune_all(
    older_than_days: int = 30,
    dry_run: bool = True,
    include_protected: bool = False,
):
    """Bulk-prune every non-protected table older than N days.
    include_protected=true also clears chart_observations + paper_portfolio."""
    from db_pruner import prune_all
    return prune_all(
        older_than_days=older_than_days,
        dry_run=dry_run,
        include_protected=include_protected,
    )


@app.post("/api/admin/scan-start")
def api_admin_scan_start(background_tasks: BackgroundTasks, tf: str = "1d", universe: str = "sp500", min_store_score: float = 5):
    from turbo_engine import run_turbo_scan, get_turbo_progress
    if get_turbo_progress().get("running"):
        raise HTTPException(status_code=409, detail="Scan already running")
    background_tasks.add_task(run_turbo_scan, tf, universe, 8, 5, False, 0, False, min_store_score)
    return {"ok": True, "tf": tf, "universe": universe, "min_store_score": min_store_score}


def compute_all_signals(df, ticker: str = "?", tf: str = "1d"):
    """Run every per-bar signal engine on one OHLCV frame and return them bundled.

    Extracted from api_bar_signals (audit #5) so the engine set is a single named,
    reusable, testable unit. Each engine is wrapped so a failure is LOGGED (which
    engine, which ticker) and falls back to an empty frame, instead of silently
    blanking the whole row. This is a pure relocation: the engine calls and their
    fallbacks are byte-for-byte the same as the previous inline version, so signal
    output is unchanged.

    Returns a SimpleNamespace with: sig_df, wlnbb, f_sigs, fly_sigs, g_sigs,
    b_sigs, combo_df, vabs, wick, ultra260, ultraV2, tz_state_ser.
    """
    import pandas as pd
    import numpy as np
    from types import SimpleNamespace
    from signal_engine import compute_g_signals, compute_b_signals
    from f_engine import compute_f_signals
    from fly_engine import compute_fly_series
    from vabs_engine import compute_vabs
    from wick_engine import compute_wick
    from ultra_engine import compute_260308_l88, compute_ultra_v2
    from combo_engine import compute_tz_state

    _EDF = pd.DataFrame()

    def _safe_engine(name, fn, fallback):
        try:
            return fn()
        except Exception as _e:
            log.warning("bar_signals: engine %s failed for %s [%s]: %s",
                        name, ticker, tf, _e)
            return fallback

    return SimpleNamespace(
        sig_df       = _safe_engine("compute_signals",     lambda: compute_signals(df),     _EDF),
        wlnbb        = _safe_engine("compute_wlnbb",        lambda: compute_wlnbb(df),       _EDF),
        f_sigs       = _safe_engine("compute_f_signals",   lambda: compute_f_signals(df),   _EDF),
        fly_sigs     = _safe_engine("compute_fly_series",  lambda: compute_fly_series(df),  _EDF),
        g_sigs       = _safe_engine("compute_g_signals",   lambda: compute_g_signals(df),   _EDF),
        b_sigs       = _safe_engine("compute_b_signals",   lambda: compute_b_signals(df),   _EDF),
        combo_df     = _safe_engine("compute_combo",       lambda: compute_combo(df),       _EDF),
        vabs         = _safe_engine("compute_vabs",        lambda: compute_vabs(df),        _EDF),
        wick         = _safe_engine("compute_wick",        lambda: compute_wick(df),        _EDF),
        ultra260     = _safe_engine("compute_260308_l88",  lambda: compute_260308_l88(df),  _EDF),
        ultraV2      = _safe_engine("compute_ultra_v2",    lambda: compute_ultra_v2(df),    _EDF),
        tz_state_ser = _safe_engine("compute_tz_state",    lambda: compute_tz_state(df),
                                    pd.Series(0, index=df.index, dtype=np.int8)),
    )


@app.get("/api/brain/decisions")
def api_brain_decisions(max_age: int = 0, drawdown: float = 0.0, losing_streak: int = 0,
                        critique: bool = False):
    """🧠 Decision brain: run the layer-2→5→8 spine over today's real edge fires and return
    BUY plans with their full chain (regime→candidate→sizing→portfolio). Read-only.
    critique=true also runs the LLM agents (regime-synth + adversarial critic on the allocated
    set) — slower, needs ANTHROPIC_API_KEY; fail-open otherwise."""
    try:
        from brain.live import run_universe
        return run_universe(max_age=max_age, drawdown=drawdown, losing_streak=losing_streak,
                            critique=critique)
    except Exception as e:
        return {"error": str(e), "decisions": []}


@app.get("/api/acc-steps/{ticker}")
def api_acc_steps(ticker: str):
    """⬇ ACC_TR steps with their zone segments for the chart (backend/acc_steps.py). Display only."""
    try:
        from acc_steps import steps_for
        return steps_for(ticker)
    except Exception as e:
        return {"ticker": ticker.upper(), "steps": [], "error": str(e)[:200]}


@app.get("/api/pumps/latest")
def api_pumps_latest(date: str = ""):
    """🚀 The session's pumps + their nearest historical analogs (backend/pump_analog.py, built nightly → data/pumps/)."""
    import json, re
    d = date if re.fullmatch(r"\d{4}-\d{2}-\d{2}", date or "") else "latest"
    p = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "pumps", f"{d}.json")
    try:
        with open(p) as f:
            return json.load(f)
    except FileNotFoundError:
        return {"error": f"no pump file for {d}", "pumps": []}


@app.get("/api/brain/heartbeat")
def api_brain_heartbeat(mode: str = "auto", dry: bool = False):
    """🫀 Is the Brain alive? Concrete checks on logs / files / DB (brain/heartbeat.py), green · yellow · red."""
    try:
        from brain.heartbeat import run as _hb
        return _hb(mode if mode in ("auto", "morning", "evening") else "auto", write=not dry)
    except Exception as e:
        return {"status": "red", "problems": [{"check": "heartbeat", "level": "red", "msg": f"heartbeat crashed: {e}"}]}


@app.get("/api/brain/regime")
def api_brain_regime():
    """🧠 Current market regime permission verdict (layer 2)."""
    try:
        from brain.regime import current_regime
        return current_regime()
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/learn")
def api_brain_learn(apply: bool = False):
    """🧠 Self-learning step: blend own closed-trade outcomes with historical priors, propose
    (or apply) tier changes to the registry, and log lessons to the brain's own memory.
    Dry-run by default; apply=true commits. Writes ONLY to brain/ files — nothing external."""
    try:
        from brain.learn import calibrate
        return calibrate(apply=apply)
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/revalidate")
def api_brain_revalidate(apply: bool = False):
    """🧠 Data-learning: re-path-sim every live edge on today's frame, compare recent years to
    history, flag/demote decayed edges. Learns from the data itself (independent of own trades).
    Dry-run by default; writes ONLY to brain/ files."""
    try:
        from brain.learn import revalidate
        return revalidate(apply=apply)
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/mine")
def api_brain_mine(apply: bool = False):
    """🧠 Self-discovery: search base×conditioner signal combinations, path-sim each, and promote
    only those that survive the OOS gate (walk-forward + worst-year + DSR + family-PBO + lift).
    HEAVY (~minutes, builds the frame + hundreds of path-sims). Dry-run by default; apply=true
    writes survivors to brain/mined_combos.json + registry so the spine fires them."""
    try:
        from brain.miner import mine
        return mine(apply=apply)
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/discoveries")
def api_brain_discoveries():
    """🧠 What the brain has auto-discovered: promoted mined combos + realized per-signal outcomes
    (which active signals actually paid on closed trades). Read-only."""
    import json as _json, os as _os
    try:
        from brain import fingerprint
        mc_path = _os.path.join(_os.path.dirname(__file__), "brain", "mined_combos.json")
        mined = _json.load(open(mc_path)) if _os.path.exists(mc_path) else []
        return {"mined": mined, "realized": fingerprint.combo_stats()}
    except Exception as e:
        return {"error": str(e), "mined": [], "realized": {}}


@app.get("/api/brain/auto-take")
def api_brain_auto_take(apply: bool = False, max_age: int = 1):
    """🧠 Paper 'auto-click +take': open today's allocated BUYs into the paper book automatically.
    NO real money / NO broker — writes ONLY brain/book.json. Idempotent (skips already-open).
    apply=false previews; apply=true opens them. Feeds the autonomous paper-learning loop."""
    try:
        from brain.live import auto_take
        return auto_take(max_age=max_age, apply=apply)
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/e1book")
def api_brain_e1book(update: bool = False):
    """📈 E1 paper book (2026-11-29, user "ki, A da B orive gaakete"): every E1 earnings-reaction event as a 2.5 % paper position
    (max 40, Book exit), OVERLAY (idle → SPY) and SLEEVE (idle → cash) vs SPY. update=true books every complete session not yet
    booked (idempotent; paper_loop.sh calls it after auto-take). Writes ONLY brain/book_e1.json. No broker, no real money."""
    try:
        from brain import e1book
        res = e1book.update(apply=True) if update else None
        return {"update": res, **e1book.overview()} if update else e1book.overview()
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/slotbook")
def api_brain_slotbook(update: bool = False):
    """🌡 SLOTS paper book (2026-12-14, user "ki, daamate mesame wigni"): 📘 STRICT's own trades with the vol-target slot limit
    (REGIME_EXPO_V1 R2: round(10 × clip(16 % / SPY 20-day vol at the previous close, 0.3, 1)); excess sold at the open, new fills
    copied only while there is room). update=true books every complete session not yet booked (idempotent; paper_loop.sh calls
    it after auto-take). Reads brain/book.json, writes ONLY brain/book_slots.json. STRICT / FULL are not touched. No broker."""
    try:
        from brain import slotbook
        res = slotbook.update(apply=True) if update else None
        return {"update": res, **slotbook.overview()} if update else slotbook.overview()
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/auto-close")
def api_brain_auto_close(apply: bool = False):
    """🧠 Paper auto-EXIT: close open paper positions that hit the validated exit rule (structural
    stop / 25% trailing / 60-bar). Writes ONLY brain/book.json (+ autopsy). apply=false previews."""
    try:
        from brain.live import auto_close
        return auto_close(apply=apply)
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/pending")
def api_brain_pending():
    """🎯 Pullback entry orders waiting for their dip-and-reclaim trigger (brain/pending.json)
    + each order's live status (bars waited / bars left) — a cheap read, no frame build."""
    try:
        from brain import pending
        st = pending.check_fills(apply=False)
        return {"orders": pending.list_pending(),
                "would_fill": st["filled"], "would_expire": st["expired"],
                "waiting": st["waiting"]}
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/answer-requests")
def api_brain_answer_requests(apply: bool = False):
    """🧠 Delegate the brain's open 'needs your input' questions to the OPUS decider
    (2026-08-03, user request). Opus answers under hard honesty rules (paper fill = plan
    price; catalysts never invented — policy answers only). apply=false previews the
    answers; apply=true records them via requests.answer(by='opus-5') so they APPLY to the
    book (fill correction / catalyst note) and land in the learning log."""
    try:
        from brain import agents, journal
        from brain import requests as breq
        open_reqs = breq.list_requests(status="open")
        if not open_reqs:
            return {"applied": apply, "open": 0, "answers": []}
        res = agents.answer_requests(open_reqs, book=journal.open_positions())
        out = []
        for a in res.get("answers", []):
            rec = {"id": a["id"], "value": a["value"], "note": a.get("note", "")}
            if apply:
                r = breq.answer(a["id"], a["value"], by="opus-5")
                rec["applied"] = r.get("applied")
            out.append(rec)
        return {"applied": apply, "open": len(open_reqs), "answers": out,
                "model": res.get("model")}
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/auto-answer")
def api_brain_auto_answer(apply: bool = False):
    """❓ The routine answers the brain's own open questions from its own data (user 2026-11-01): paper fill = the
    recorded paper fill; catalyst = SEC report dates (next one marked as a cadence estimate). Unanswerable ones stay
    open in `left`. apply=false previews."""
    try:
        from brain.requests_auto import auto_answer
        return auto_answer(apply=apply)
    except Exception as e:
        return {"error": str(e)}


def _brain_today(base: str, ov: dict) -> dict:
    """🏠 The last paper-loop run as plain facts for the Brain home page (user 2026-11-04: "what did it buy today, what
    did it sell today"): the auto-close and auto-take replies of the LAST run in ~/Library/Logs/sachoki_paperloop.log,
    joined to the books (setup title, shares, stop, current P&L) and closed.json; plus 📗 FULL's latest decisions."""
    import json as _json
    from datetime import datetime as _dt
    here = os.path.dirname(os.path.abspath(__file__))
    try:
        with open(os.path.expanduser("~/Library/Logs/sachoki_paperloop.log"), errors="replace") as f:
            lines = f.readlines()[-80:]
    except Exception:
        lines = []
    starts = [i for i, l in enumerate(lines) if "paper_loop start" in l]
    run = lines[starts[-1]:] if starts else []
    close, take = {}, {}
    for i, l in enumerate(run):
        nxt = run[i + 1].strip() if i + 1 < len(run) else ""
        if nxt.startswith("{"):
            try:
                d = _json.loads(nxt)
            except Exception:
                continue
            if "auto-close:" in l:
                close = d
            elif "auto-take:" in l:
                take = d
    run_at = run[0][1:17] if run else None
    done = any("paper_loop done" in l for l in run)

    def _book(name):
        try:
            with open(os.path.join(here, "brain", name)) as f:
                return _json.load(f)
        except Exception:
            return {}
    bk = _book("book.json")
    bpos = {p.get("ticker"): p for p in bk.get("positions", [])}
    live = {p.get("ticker"): p for p in (ov.get("positions") or [])}
    bought = []
    for t in take.get("taken", []) or []:
        p, lv = bpos.get(t.get("ticker"), {}), live.get(t.get("ticker"), {})
        bought.append({"ticker": t.get("ticker"), "book": "STRICT", "setup": p.get("edge_title") or t.get("edge"),
                       "entry": t.get("entry") or p.get("entry"), "opened": t.get("opened") or p.get("opened"),
                       "shares": p.get("shares"), "stop": p.get("stop"), "target": p.get("target"), "order_below": t.get("below"),
                       "value": round(float(p.get("shares") or 0) * float(t.get("entry") or p.get("entry") or 0), 2) or None,
                       "last": lv.get("last"), "unrealized": lv.get("unrealized"), "unrealized_pct": lv.get("unrealized_pct")})
    hist = {}
    for c in (ov.get("closed") or []):
        hist[c.get("ticker")] = c
    sold = []
    for c in close.get("closed", []) or []:
        h = hist.get(c.get("ticker"), {})
        sold.append({"ticker": c.get("ticker"), "book": "STRICT", "exit": c.get("exit"), "pnl": c.get("pnl"),
                     "reason": c.get("reason"), "verdict": c.get("verdict"), "setup": h.get("edge"), "opened": h.get("opened")})
    held = [{"ticker": k.get("ticker"), "bars": k.get("bars_held"), "pct": k.get("unrealized_pct")} for k in close.get("kept", []) or []]
    pick = lambda xs, keys: [{k: x.get(k) for k in keys} for x in (xs or [])]
    full = {}
    try:
        fp = os.path.join(base, "full_decisions_today.json")
        with open(fp) as f:
            fd = _json.load(f)
        full = {"at": _dt.fromtimestamp(os.path.getmtime(fp)).strftime("%Y-%m-%d %H:%M"),
                "rows": pick(fd if isinstance(fd, list) else [], ("ticker", "action", "size", "reason"))}
    except Exception:
        pass
    return {"run_at": run_at, "done": done, "as_of": take.get("as_of"),
            "bought": bought, "sold": sold, "held": held,
            "placed": pick(take.get("placed"), ("ticker", "edge", "below", "shares", "fire_date")),
            "waiting": pick(take.get("waiting"), ("ticker", "below", "bars_waited", "bars_left")),
            "expired": pick(take.get("expired"), ("ticker", "edge_title", "below", "why")),
            "skipped": pick(take.get("skipped"), ("ticker", "why")),
            "opus": take.get("opus"), "account": take.get("account") or close.get("account"),
            "shadow": take.get("shadow"), "full": full,
            "error": None if take else "the last run's auto-take reply is not in the log"}


@app.get("/api/brain/overview")
def api_brain_overview():
    """🧠 One read for the Brain panel's top block (user 2026-11-01: "it is not clear what is happening"): the routine's
    daily report files (reports/brain_daily — summary, both books, health, heartbeat, today's decisions, notes, open
    positions of both books) + when each was built + the daily schedule. Read-only, no frame build."""
    import json as _json
    from datetime import datetime as _dt
    base = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "reports", "brain_daily")

    def rd(name, default):
        p = os.path.join(base, name + ".json")
        try:
            with open(p) as f:
                return _json.load(f), _dt.fromtimestamp(os.path.getmtime(p)).strftime("%Y-%m-%d %H:%M")
        except Exception:
            return default, None
    out = {}
    for k, d in (("summary", []), ("compare", []), ("health", []), ("heartbeat", {}), ("decisions", []), ("notes", []),
                 ("positions", []), ("positions_full", []), ("history", []), ("drift", []), ("shadow", {}), ("closed", [])):
        out[k], out[k + "_at"] = rd(k, d)
    out["routine_notes_at"] = rd("notes_today", [])[1]
    try:                                                     # 📏 managed SPY yardstick (VOLTGT_SPY_V1 H2 ✅; user ✅ 2026-11-29)
        from brain.benchmark import managed_curve as _mc, current_weight as _cw
        _h = out.get("history") or []
        _anc = next((r["date"] for r in _h if r.get("equity_spy") == 10000.0), None)
        if _anc:
            _vt = _mc([r["date"] for r in _h], _anc)
            _lv = _mc([r["date"] for r in _h], _anc, cap=1.5)    # ⚖️ LEVER_VT_V1 H1 line (cap 150 %; user ✅ 2026-12-18)
            for r in _h:
                if r["date"] in _vt:
                    r["equity_vt"] = _vt[r["date"]]
                if r["date"] in _lv:
                    r["equity_lv"] = _lv[r["date"]]
        out["vt_weight"] = _cw()
        out["lv_weight"] = _cw(1.5)
    except Exception as e:
        out["vt_error"] = str(e)[:200]
    try:                                                     # 📈 E1 paper book (E1_BOOK_V1 → forward E1_BOOK_FWD; user ✅ 2026-11-29)
        from brain.e1book import overview as _e1ov
        out["e1book"] = _e1ov()
    except Exception as e:
        out["e1book"] = {"error": str(e)[:200]}
    try:                                                     # 🌡 SLOTS paper book — STRICT's trades with the vol-target slot limit (user ✅ 2026-12-14)
        from brain.slotbook import overview as _sbov
        out["slotbook"] = _sbov()
    except Exception as e:
        out["slotbook"] = {"error": str(e)[:200]}
    try:                                                     # 🌡 vol-target slots — shadow, report-only (REGIME_EXPO_V1)
        from brain.policy import vol_target_shadow as _vt
        out["vol_target"] = _vt()
    except Exception as e:
        out["vol_target"] = {"error": str(e)[:200]}
    try:                                                     # 📏 1/ATR position size — shadow, report-only (POS_RISK_SIZE_V1)
        from brain.policy import atr_size_shadow as _as
        out["atr_size"] = _as()
    except Exception as e:
        out["atr_size"] = {"error": str(e)[:200]}
    _keep = ("setup", "title", "tier", "status", "status_code", "reason", "ref_mean", "post_mean", "post_lo", "post_hi", "post_days", "built")
    out["drift"] = [{k: r.get(k) for k in _keep} for r in (out["drift"] or []) if isinstance(r, dict)]
    out["answer_quality"], out["answer_quality_at"] = rd("answer_quality", {})
    out["proposals"], out["proposals_at"] = rd("proposals", {})
    out["stories"], out["stories_at"] = rd("stories_quality", {})
    try:                                                   # what each gate really does (gates.GATE_MODE) + the run journal
        from brain.gates import describe as _gd
        from brain.runlog import last as _runs
        out["gates_meta"], out["runs"] = _gd(), _runs()
    except Exception as e:
        out["gates_meta"], out["runs"] = [], {"error": str(e)[:120]}
    try:
        _wr = os.path.join(base, "weekly_review.md")
        with open(_wr) as f:
            out["weekly_review"] = f.read()[:6000]
        out["weekly_review_at"] = _dt.fromtimestamp(os.path.getmtime(_wr)).strftime("%Y-%m-%d %H:%M")
    except Exception:
        out["weekly_review"], out["weekly_review_at"] = None, None
    # read requests.json directly (no sync — sync() rebuilds the gap scan, ~5 s); newest answers with their evidence
    try:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "brain", "requests.json")) as f:
            _rq = _json.load(f)
        out["open_questions"] = sum(1 for r in _rq if r.get("status") == "open")
        out["answers"] = sorted([{k: r.get(k) for k in ("id", "kind", "ticker", "answer", "answered_by", "answered_at", "confidence",
                                                       "resolver", "valid_until", "sources")}
                                 for r in _rq if r.get("status") == "answered"], key=lambda r: r.get("answered_at") or "", reverse=True)[:12]
        out["open_list"] = [{k: r.get(k) for k in ("id", "kind", "ticker", "question")} for r in _rq if r.get("status") == "open"]
    except Exception:
        out["open_questions"], out["answers"], out["open_list"] = None, [], []
    try:
        out["today"] = _brain_today(base, out)
    except Exception as e:
        out["today"] = {"error": str(e)[:200]}
    # the jobs follow New York time (nightly_gate.py, ny_jobs.py); shown in this Mac's time, so US clock changes and travel are
    # right by themselves (2026-12-30: the page still showed the October times). Only the routine has a fixed local time.
    from zoneinfo import ZoneInfo as _ZI
    _ny = lambda h, m: _dt.now(_ZI("America/New_York")).replace(hour=h, minute=m).astimezone().strftime("%H:%M")
    out["schedule"] = [
        {"at": _ny(17, 30), "what": "nightly data update (bars, stores, signals)"},
        {"at": _ny(2, 0), "what": "brain learn — calibrate + revalidate"},
        {"at": _ny(2, 30), "what": "🫀 heartbeat (morning checks)"},
        {"at": _ny(9, 35), "what": "📘 STRICT paper loop — close exits, fill dip orders, queue new orders, answer questions; 📙 SHADOW observes every candidate"},
        {"at": "19:28", "what": "🧠 routine — 📗 FULL decisions, fixes, report, dashboard"},
        {"at": _ny(11, 30), "what": "🫀 heartbeat (evening checks)"},
    ]
    return out


@app.get("/api/analytics/atoms")
def api_analytics_atoms(q: str = "", limit: int = 60):
    """🔬 Analytics Center (phase 2): search the atom store — Superchart marks, Edge fires (EDGE: hist / EDGEP: prod),
    path-feature bins (P:) and context (C:). Read-only, memory-mapped."""
    try:
        from analytics.engine import search_atoms
        return {"atoms": search_atoms(q, min(int(limit), 300))}
    except Exception as e:
        return {"error": str(e)[:300]}


@app.post("/api/analytics/eval")
def api_analytics_eval(body: dict = Body(...)):
    """🔬 Evaluate ANY combination (analytics/engine.py docstring): standard report — h5/h10/h20/Book60, day-cluster CI, block
    CI, date-matched placebo, years / eras / SPY regime / price band / persistence, components + interaction. Every call goes to
    the trial ledger. Descriptive only — a verdict needs the replication gate + a sealed study."""
    try:
        from analytics.engine import evaluate
        return evaluate(body)
    except KeyError as e:
        return {"error": f"unknown atom: {e}"}
    except Exception as e:
        log.exception("analytics eval failed")
        return {"error": str(e)[:300]}


@app.get("/api/analytics/ledger")
def api_analytics_ledger(limit: int = 50):
    """🔬 The trial ledger: every combination evaluated (console, agents, miners), newest first."""
    import json as _json
    from analytics.engine import LEDGER
    try:
        with open(LEDGER) as f:
            rows = [_json.loads(l) for l in f.read().splitlines()[-int(limit):]]
        return {"trials": rows[::-1]}
    except FileNotFoundError:
        return {"trials": []}


@app.get("/api/analytics/beliefs")
def api_analytics_beliefs(as_of: str = "", family: str = "", q: str = "", sort: str = "p_next6_cal", limit: int = 300):
    """🌦 Belief cards (N5.1): every signal's filtered level, P(next 6 months > 0) calibrated, class, drift — as of a month-end."""
    try:
        from analytics.beliefs import table
        return table(as_of or None, family or None, q, sort, limit)
    except Exception as e:
        return {"error": str(e)[:300]}


@app.get("/api/analytics/belief")
def api_analytics_belief(signal: str):
    """🌦 One signal's belief history (every month-end snapshot since 2008) with the realised next 6 months."""
    try:
        from analytics.beliefs import history
        return history(signal)
    except Exception as e:
        return {"error": str(e)[:300]}


@app.get("/api/analytics/datediff")
def api_analytics_datediff(a: str, b: str, top: int = 25):
    """📅 What the center believed on date a vs date b, the biggest moves and why (settled fire days, factor share, class)."""
    try:
        from analytics.beliefs import diff
        return diff(a, b, top)
    except Exception as e:
        return {"error": str(e)[:300]}


@app.get("/api/analytics/factors")
def api_analytics_factors(kind: str = "book60", window: int = 60):
    """🧭 Daily factor returns (N0.5): RS, momentum, reversal, drawdown, size — rolling mean and today's percentile."""
    try:
        from analytics.beliefs import factors, calibration
        out = factors(kind, window)
        try:
            c = calibration(); out["calibration"] = {k: v for k, v in c.items() if not k.startswith("map_")}
        except Exception:
            pass
        return out
    except Exception as e:
        return {"error": str(e)[:300]}


@app.get("/api/analytics/tournament")
def api_analytics_tournament(signal: str = ""):
    """⚔️ Forecaster tournament (N5.2): walk-forward leaderboard, Diebold-Mariano vs the Kalman belief, ensemble weights,
    and for one signal every forecaster's next-6-months forecast against the realised value."""
    try:
        from analytics.beliefs import tournament
        return tournament(signal or None)
    except Exception as e:
        return {"error": str(e)[:300]}


@app.get("/api/analytics/motion")
def api_analytics_motion():
    """🌊 L8 motion lab: continuation / reversal map (L8.2), and the other motion modules as they are built."""
    out = {}
    try:
        from analytics.n82_persist import read as _p
        out["persist"] = _p()
    except Exception as e:
        out["persist"] = {"error": str(e)[:200]}
    for mod, key in (("n81_anatomy", "anatomy"), ("n83_life", "life"), ("n84_regime", "regime")):
        try:
            m = __import__(f"analytics.{mod}", fromlist=["read"]); out[key] = m.read()
        except Exception:
            out[key] = None
    try:                                                          # 🛑 STOP_MAP_V1 (sealed study) — the stop map, descriptive display
        import json as _j
        _sp = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "research_out", "stop_map_v1", "RESULT.json")
        out["stops"] = _j.load(open(_sp)) if os.path.exists(_sp) else None
    except Exception:
        out["stops"] = None
    return out


@app.get("/api/analytics/nodes")
def api_analytics_nodes():
    """🧩 The Analytics Center DAG: every node, what it does, its artefact's last update, its last orchestrator run; the agents."""
    try:
        from analytics.orchestrator import node_map
        return node_map()
    except Exception as e:
        return {"error": str(e)[:300]}


@app.get("/api/analytics/home")
def api_analytics_home(rebuild: bool = False):
    """🏠 Today's analytics report (N7.3): belief moves with the reason, factor weather, tournament, discovery, drift / forward /
    health alerts. Built nightly by the orchestrator; rebuild=true recomputes it now (light, ~10 s)."""
    try:
        from analytics import monitors
        r = None if rebuild else monitors.latest()
        return r or monitors.report(log=lambda *a: None)
    except Exception as e:
        return {"error": str(e)[:300]}


@app.get("/api/analytics/why")
def api_analytics_why(signal: str = ""):
    """🔍 Miner D (N4.4): for a validated signal, the replicated contexts that help / hurt it and its failure types."""
    try:
        from analytics.n44_why import read
        return read(signal or None)
    except Exception as e:
        return {"error": str(e)[:300]}


@app.get("/api/analytics/why/explain")
def api_analytics_why_explain(signal: str, ticker: str, d: str):
    """🔍 N5.4: explain ONE fire — base + the replicated contexts present on that bar + the nearest failure type."""
    try:
        from analytics.n44_why import explain
        return explain(signal, ticker, d[:10])
    except Exception as e:
        return {"error": str(e)[:300]}


@app.get("/api/analytics/bar-atoms")
def api_analytics_bar_atoms(ticker: str, d: str):
    """🔬 Superchart bar → console: every atom that fired on (ticker, d) in the lake, plus the bar's P:/C: context."""
    try:
        from analytics.bar_atoms import bar_atoms
        return bar_atoms(ticker, d[:10])
    except Exception as e:
        return {"error": str(e)[:300]}


@app.get("/api/analytics/range-atoms")
def api_analytics_range_atoms(ticker: str, d0: str, d1: str):
    """🔬 Superchart range → console: per bar from d0 to d1 (≤ 60 bars) which atoms fired, the P:/C: context and the price path."""
    try:
        from analytics.bar_atoms import range_atoms
        return range_atoms(ticker, d0[:10], d1[:10])
    except Exception as e:
        return {"error": str(e)[:300]}


@app.get("/api/analytics/bar-mine")
def api_analytics_bar_mine(ticker: str, d: str, mode: str = "20y"):
    """⛏ Bar miner: every 1-/2-/3-mark combination of one bar's marks + context, ranked on a selection window and re-read on a
    check window (analytics/bar_miner.py). Single-flight with the other heavy scans (~10-30 s, < 1 GB)."""
    from heavy_jobs import HEAVY
    if mode not in ("20y", "2021"):
        return {"error": "mode = 20y | 2021"}
    if not HEAVY.acquire(blocking=False):
        return {"error": "სხვა მძიმე სკანი მიდის — სცადე ერთ წუთში"}
    try:
        from analytics.bar_miner import mine
        return mine(ticker, d[:10], mode)
    except Exception as e:
        log.exception("bar miner failed")
        return {"error": str(e)[:300]}
    finally:
        HEAVY.release()


@app.post("/api/analytics/bar-mine/start")
def api_analytics_bar_mine_start(body: dict = Body(...)):
    """⛏ Bar miner as a background job: returns {job} at once; poll /api/analytics/jobs/{id}, cancel with POST …/cancel."""
    from analytics import jobs
    from analytics.bar_miner import mine
    t, d, mode = str(body.get("ticker", "")).upper(), str(body.get("d", ""))[:10], body.get("mode", "20y")
    d0, hz, tol = str(body.get("d0") or "")[:10] or None, body.get("horizon", "book60"), int(body.get("tol", 1)) if str(body.get("tol", 1)) in ("0", "1") else 1
    if not t or not d or mode not in ("20y", "2021") or hz not in ("h5", "h10", "h20", "book60"):
        return {"error": "ticker, d, [d0], mode = 20y | 2021, horizon = h5 | h10 | h20 | book60"}
    return {"job": jobs.start("bar-mine", {"ticker": t, "d": d, "d0": d0, "mode": mode, "horizon": hz, "tol": tol},
                              lambda log, stop: mine(t, d, mode, log=log, stop=stop, d0=d0, horizon=hz, tol=tol))}


@app.post("/api/analytics/situation-search/start")
def api_analytics_situation_search_start(body: dict = Body(...)):
    """🔎 search by word (analytics/situations.search) as a background job: the situation alone, the combination alone, inside / outside it."""
    from analytics import jobs
    from analytics.situations import search
    sid, terms, mode = str(body.get("situation", "")), body.get("terms") or None, body.get("mode", "20y")
    if not sid or mode not in ("20y", "2021"):
        return {"error": "situation, [terms], mode = 20y | 2021"}
    return {"job": jobs.start("situation-search", {"situation": sid, "mode": mode, "n_terms": len(terms or [])},
                              lambda log, stop: search(sid, terms, mode, log=log, stop=stop))}


@app.post("/api/analytics/word-search/start")
def api_analytics_word_search_start(body: dict = Body(...)):
    """🔎 search by observable words v1 (analytics/words.search) as a background job."""
    from analytics import jobs
    from analytics.words import search, BYID
    ws, terms, mode = body.get("words") or [], body.get("terms") or None, body.get("mode", "20y")
    ws = [w if isinstance(w, dict) else {"id": w, "lag": 0} for w in ws]
    if not ws or any(w.get("id") not in BYID for w in ws) or mode not in ("20y", "2021"):
        return {"error": "words = [{id, lag}], [terms], mode = 20y | 2021"}
    return {"job": jobs.start("word-search", {"words": ws, "mode": mode}, lambda log, stop: search(ws, terms, mode, log=log, stop=stop))}


@app.get("/api/analytics/quick-check/columns")
def api_analytics_quick_check_columns():
    """⚡ columns the quick check's condition may use (future-looking outcome columns removed)."""
    from analytics.quick_check import columns
    return {"columns": columns()}


@app.get("/api/analytics/quick-check/catalogue")
def api_analytics_quick_check_catalogue():
    """⚡🧩 every lake atom (Superchart marks + Edge fires) and the context bins, for the Superchart-style picker."""
    from analytics.quick_check import catalogue
    return catalogue()


@app.post("/api/analytics/quick-check/terms/start")
def api_analytics_quick_check_terms_start(body: dict = Body(...)):
    """⚡🧩 quick check on Superchart signals (lake atoms, AND / NOT / within n bars) → raw returns vs same-day and random, by year / era."""
    from analytics import jobs
    from analytics.quick_check import run_terms
    terms = body.get("terms") or []; H = [h for h in (body.get("h") or ["h5", "h10", "h20"]) if h in ("h5", "h10", "h20", "book60")]
    lo, hi = str(body.get("from") or "2004-01-01"), str(body.get("to") or "2099-12-31")
    if not isinstance(terms, list) or not terms:
        return {"error": "terms = [{atom, not?, window?, in?}]"}
    return {"job": jobs.start("quick-terms", {"n_terms": len(terms), "h": H},
                              lambda log, stop: run_terms(terms, H, lo, hi, 20, log=log, stop=stop), heavy=False)}


@app.post("/api/analytics/quick-check/start")
def api_analytics_quick_check_start(body: dict = Body(...)):
    """⚡ quick signal check (analytics/quick_check.py): WHERE condition on the 1D bars → raw next-open → close+h returns, vs same-day
    bars and random same-size picks, by year — background job (single-flight with the heavy scans)."""
    from analytics import jobs
    from analytics.quick_check import run
    where = str(body.get("where") or "")
    try:
        H = [int(x) for x in str(body.get("h") or "5,10,20").replace(" ", "").split(",") if x]
    except Exception:
        return {"error": "ჰორიზონტი: რიცხვები მძიმით, მაგ. 5,10,20"}
    lo, hi, liq = str(body.get("from") or "2018-01-01"), str(body.get("to") or "2099-12-31"), bool(body.get("liquid"))
    return {"job": jobs.start("quick-check", {"where": where[:120], "h": H, "liquid": liq},
                              lambda log, stop: run(where, H, lo, hi, liq, 20, log=log, stop=stop), heavy=False)}   # ~2-7 s, ~1 GB: never queue behind the universe scans


@app.post("/api/analytics/fm/start")
def api_analytics_fm_start(body: dict = Body(...)):
    """🧮 Fama-MacBeth check of a console combination (analytics/fm_lake.py): its Book60 effect alone and with the 9 known factors
    (RS, 12-1 momentum, 60-d return, 5-d reversal, distance to the 60-d high, MAX21, ATR, price, $ volume) — background job,
    heavy lock (the first run per lake build builds the factor table, ~1 min). Descriptive only."""
    from analytics import jobs
    from analytics.fm_lake import check
    terms = body.get("terms") or []
    if not terms:
        return {"error": "ცარიელი კომბინაცია"}
    lo, hi = str(body.get("from") or "2004-01-01"), str(body.get("to") or "2099-12-31")
    return {"job": jobs.start("fm-check", {"n_terms": len(terms)}, lambda log, stop: check(terms, lo, hi, log=log, stop=stop), heavy=True)}


@app.post("/api/analytics/sit-mine/start")
def api_analytics_sit_mine_start(body: dict = Body(...)):
    """⛏⭐ situation miner (analytics/sit_miner.py): the picked saved situations combined (same bar, A → B within W bars by lag band,
    A, B → C) and ranked on the selection window, shown on the check window — background job."""
    from analytics import jobs
    from analytics.sit_miner import mine
    sids, mode, hz = body.get("sids") or None, body.get("mode", "20y"), body.get("horizon", "book60")
    try:
        w = int(body.get("window") or 120)
    except Exception:
        return {"error": "window = bars (2-250)"}
    if mode not in ("20y", "2021") or hz not in ("h5", "h10", "h20", "book60"):
        return {"error": "mode = 20y | 2021, horizon = h5 | h10 | h20 | book60"}
    return {"job": jobs.start("sit-mine", {"sids": sids, "window": w, "mode": mode, "horizon": hz},
                              lambda log, stop: mine(sids, w, mode, hz, log=log, stop=stop))}


@app.get("/api/analytics/words")
def api_analytics_words():
    from analytics.words import WORDS, VERSION
    return {"version": VERSION, "words": [{"id": w[0], "ka": w[1], "en": w[2], "emoji": w[3], "kind": w[4]} for w in WORDS]}


@app.get("/api/analytics/situations")
def api_analytics_situations():
    from analytics.situations import dictionary
    return dictionary()


@app.post("/api/analytics/situation-zones")
def api_analytics_situation_zones(body: dict = Body(...)):
    """☁️ zones of one ticker where all the given words hold (+ the code's fires inside / outside) — Superchart cloud."""
    from analytics.clouds import zones
    return zones(body.get("ticker"), body.get("words"), body.get("terms") or None, int(body.get("gap", 2)))


@app.get("/api/analytics/studies")
def api_analytics_studies():
    """📊 კვლევები: every sealed study in the ledger (+ question, verdicts, card present). Module reloaded per call (cheap) so card
    schema changes need no backend restart."""
    import importlib, analytics.studies as _S
    return importlib.reload(_S).index()


@app.get("/api/analytics/studies/{study_dir}")
def api_analytics_study_card(study_dir: str):
    """📊 one study's standard card (research_out/<dir>/card.json, else spec + RESULT.md fallback)."""
    import importlib, analytics.studies as _S
    return importlib.reload(_S).card(study_dir)


@app.post("/api/analytics/situation-summary")
def api_analytics_situation_summary(body: dict = Body(...)):
    """☁️ picker: zones / open-today per saved situation on one ticker."""
    from analytics.clouds import summary
    return summary(body.get("ticker"), body.get("favs"))


@app.post("/api/analytics/situation-today")
def api_analytics_situation_today(body: dict = Body(...)):
    """🌊 tickers in the situation on the last lake day (+ streak) and the code's fires today."""
    from analytics.clouds import today
    out = today(body.get("words"), body.get("terms") or None)
    try:                                                     # 📂 sector per ticker (2026-11-08, user "seqtorebis mixedvit"): sector_map, else the 1D DB
        import json as _json
        from studio.paths import ANALYTICS_DB as _ADB
        rows = out.get("rows") or []
        _dd_ = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data")
        _ext = os.path.join(_dd_, "sector_map_ext.json")       # + Massive SIC / name-description fill (sector_map_massive.py, sector_map_text.py)
        smap = _json.load(open(_ext if os.path.exists(_ext) else os.path.join(_dd_, "sector_map.json")))
        miss = [r["ticker"] for r in rows if not smap.get(r["ticker"])]
        db = {}
        if miss:
            import duckdb as _dd
            _c = _dd.connect(_ADB, read_only=True)
            try:
                q = ",".join("'" + t.replace("'", "") + "'" for t in miss)
                db = dict(_c.execute(f"SELECT ticker, any_value(sector) FROM bars WHERE ticker IN ({q}) AND sector IS NOT NULL AND sector <> '' GROUP BY ticker").fetchall())
            finally:
                _c.close()
        for r in rows:
            r["sector"] = smap.get(r["ticker"]) or db.get(r["ticker"]) or ""
    except Exception:
        log.debug("situation-today sector attach skipped", exc_info=True)
    return out


# ⭐ favourites + 💾 saved miner analyses (analytics/saved.py; analytics only, never read by the Brain)
@app.get("/api/analytics/saved")
def api_analytics_saved():
    from analytics import saved
    return {"favourites": saved.favourites(), "analyses": saved.analyses()}


@app.post("/api/analytics/saved/favourites")
def api_analytics_fav_add(body: dict = Body(...)):
    from analytics import saved
    return saved.add_favourite(body)


@app.post("/api/analytics/saved/favourites/{fid}")
def api_analytics_fav_update(fid: str, body: dict = Body(...)):
    from analytics import saved
    return saved.remove_favourite(fid) if body.get("delete") else saved.update_favourite(fid, body)


@app.post("/api/analytics/saved/analyses")
def api_analytics_analysis_save(body: dict = Body(...)):
    from analytics import saved
    return saved.save_analysis(body.get("result"), body.get("name"), body.get("note"))


@app.get("/api/analytics/saved/analyses/{aid}")
def api_analytics_analysis_get(aid: str):
    from analytics import saved
    try:
        return saved.analysis(aid)
    except ValueError as e:
        return {"error": str(e)}


@app.post("/api/analytics/saved/analyses/{aid}")
def api_analytics_analysis_update(aid: str, body: dict = Body(...)):
    from analytics import saved
    try:
        return saved.remove_analysis(aid) if body.get("delete") else saved.rename_analysis(aid, body.get("name") or aid)
    except ValueError as e:
        return {"error": str(e)}


@app.get("/api/analytics/jobs")
def api_analytics_jobs(kind: str = ""):
    from analytics import jobs
    return {"jobs": jobs.listing(kind or None)}


@app.get("/api/analytics/jobs/{jid}")
def api_analytics_job(jid: str, tail: int = 60):
    from analytics import jobs
    return jobs.view(jid, tail=tail) or {"error": "job არ მოიძებნა (backend გადაიტვირთა?)", "state": "gone"}


@app.post("/api/analytics/jobs/{jid}/cancel")
def api_analytics_job_cancel(jid: str):
    from analytics import jobs
    return {"cancelled": jobs.cancel(jid)}


@app.get("/api/analytics/discovery")
def api_analytics_discovery(batch: str = "", limit: int = 400):
    """⛏ Discovery engine (L4): batches, the N4.5 funnel and every candidate with the gate it failed (survivors first)."""
    try:
        from analytics.discovery import read
        return read(batch or None, limit)
    except Exception as e:
        return {"error": str(e)[:300]}


@app.get("/api/analytics/status")
def api_analytics_status():
    """🔬 Lake status: contract gates, the last orchestrator runs, atom store build stamp."""
    import json as _json, glob as _glob
    from analytics import paths as _ap
    out = {"contract": {}, "runs": [], "atoms": None}
    for p in _glob.glob(os.path.join(_ap.CONTRACT, "status_*.json")):
        try:
            d = _json.load(open(p)); out["contract"][d["stage"]] = {"gate": d["gate"], "at": d["at"], "failed": d["failed"]}
        except Exception:
            pass
    try:
        out["runs"] = [_json.loads(l) for l in open(_ap.RUNS).read().splitlines()[-30:]][::-1]
    except Exception:
        pass
    try:
        m = _json.load(open(os.path.join(_ap.LAKE, "atoms", "atoms.json")))
        out["atoms"] = {"built": m["built"], "sparse": len(m["names"]), "dense": len(m["dense"])}
    except Exception:
        pass
    return out


@app.get("/api/brain/day-trace")
def api_brain_day_trace(rebuild: bool = False):
    """🧭 The last paper-loop run as a funnel + one row per fired ticker (stage reached, why it stopped) — written by
    auto_take(apply) at 17:30. rebuild=true re-runs the decision pass now as a PREVIEW (no orders) and rewrites the file."""
    import json as _json
    p = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "reports", "brain_daily", "day_trace.json")
    try:
        if rebuild:
            from brain.live import run_universe, _write_day_trace
            res = run_universe()
            _write_day_trace(res, [], [], {"filled": [], "expired": []})
            with open(p) as f:
                d = _json.load(f)
            d["preview"] = True
            with open(p, "w") as f:
                _json.dump(d, f, ensure_ascii=False, default=str)
        with open(p) as f:
            return _json.load(f)
    except FileNotFoundError:
        return {"error": "no day trace yet — written by the 17:30 paper loop (or ?rebuild=true)"}
    except Exception as e:
        return {"error": str(e)}


@app.post("/api/brain/proposals/decide")
def api_brain_proposal_decide(body: dict = Body(...)):
    """🔁 The user's yes / no on a monitor's proposal (brain/loopclose.py). Body {id, approve}. An approved size proposal
    becomes an override that gates.evaluate() applies to that setup from the next run."""
    try:
        from brain.loopclose import decide
        return decide(str(body["id"]), bool(body.get("approve")), by="user (panel)")
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/ask")
def api_brain_ask(ticker: str, llm: bool = True):
    """🗣 Ask the Brain: would it buy TICKER now, and why / why not. Runs the ticker through the live decision path
    (setups → 20 gates → sizing) + its slot in the last run + books / drift / report date, and a Georgian explanation by
    Claude from those facts only (brain/ask.py). Read-only."""
    try:
        from brain.ask import explain
        return explain(ticker, use_llm=llm)
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/rebuild-report")
def api_brain_rebuild_report():
    """Re-run brain/daily_report.py (read-only report builder) so the overview reflects the books right now."""
    import subprocess
    try:
        r = subprocess.run([sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), "brain", "daily_report.py")],
                           capture_output=True, text=True, timeout=300, cwd=os.path.dirname(os.path.abspath(__file__)))
        return {"rc": r.returncode, "tail": (r.stdout or r.stderr)[-400:]}
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/learning-log")
def api_brain_learning_log():
    """🧠 The brain's own growing memory — why it changed its mind over time."""
    try:
        from brain.learn import learning_log, outcome_stats, posterior_table
        try:
            post = posterior_table()
        except Exception as pe:          # display-only — never break the log
            post = {"error": str(pe)}
        return {"log": learning_log(), "outcomes": outcome_stats(), "posterior": post}
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/map")
def api_brain_map():
    """🧠 The brain's self-portrait for the 🕸 Brain-Map tab: neurons (modules/agents/layers),
    the decision wiring, knowledge counts, data freshness, and its live GAPS. Read-only."""
    try:
        from brain.introspect import brain_map
        return brain_map()
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/requests")
def api_brain_requests(status: str = ""):
    """🧠 Self-directed data requests — questions the brain raised because it can't get the data
    itself (real fill price, earnings/catalyst, outcome logging, config). ?status=open to filter."""
    try:
        from brain.requests import list_requests
        return {"requests": list_requests(status or None)}
    except Exception as e:
        return {"error": str(e), "requests": []}


@app.post("/api/brain/requests/answer")
def api_brain_answer(body: dict = Body(...)):
    """Answer one data request. Body: {id, answer}. The brain records it + applies where it can
    (a fill price corrects the book; a catalyst flags the position). Writes only brain/ files."""
    try:
        from brain.requests import answer
        return answer(body["id"], str(body["answer"]))
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/journal")
def api_brain_journal():
    """🧠 Live paper book: open positions + account state (L9)."""
    try:
        from brain import journal
        return {"account": journal.account_state(), "positions": journal.open_positions()}
    except Exception as e:
        return {"error": str(e)}


@app.post("/api/brain/journal/open")
def api_brain_open(pos: dict = Body(...)):
    """Record a taken trade into the paper book (feeds the risk envelope)."""
    try:
        from brain import journal
        return journal.open_position(pos)
    except Exception as e:
        return {"error": str(e)}


@app.post("/api/brain/journal/close")
def api_brain_close(body: dict = Body(...)):
    """Close a position at exit_price. Body: {ticker, exit_price, reason?}. Returns the closed
    record WITH its autopsy (why it was a good buy or a failure) auto-attached."""
    try:
        from brain import journal
        return journal.close_position(body["ticker"], float(body["exit_price"]), body.get("reason", ""))
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/brain/closed")
def api_brain_closed():
    """🧠 Closed trades (newest first), each with its deterministic autopsy: verdict, R-multiple,
    attribution (edge behaved / edge-miss / regime-drag) and the lesson. Read-only."""
    try:
        from brain import journal
        return {"closed": journal.closed_trades()}
    except Exception as e:
        return {"error": str(e), "closed": []}


@app.get("/api/brain/postmortem")
def api_brain_postmortem(ticker: str):
    """🧠 LLM narrative post-mortem for one closed trade — the human 'why it worked / why it failed',
    layered on the deterministic autopsy. Fail-open (no key -> returns the autopsy lesson)."""
    try:
        from brain import journal, agents, autopsy
        tk = ticker.upper().strip()
        trade = next((c for c in journal.closed_trades() if c.get("ticker") == tk), None)
        if not trade:
            return {"error": f"{tk} not in closed trades"}
        analysis = trade.get("analysis") or autopsy.analyze(trade)
        return {"ticker": tk, "analysis": analysis, "narrative": agents.postmortem(trade, analysis)}
    except Exception as e:
        return {"error": str(e)}


@app.get("/api/anatomy-history/{ticker}")
def api_anatomy_history(ticker: str, limit: int = 5000):
    """Full ▽△ Bottom-Anatomy history for ONE ticker from data/anatomy_signals.parquet (the nightly
    anatomy_build.py port of the /api/day1h definition). Lets the Superchart CSV export score the
    V4 anatomy keys (x_anat_*) on EVERY bar instead of only the ~300 days /api/day1h is asked for.
    Read-only, additive: {marks: [{date, anat_v, anat_s, anat_rs}]} oldest→newest."""
    import os
    import pyarrow.parquet as pq
    from studio.paths import DATA_DIR
    tk = ticker.upper().strip()
    path = os.path.join(DATA_DIR, "anatomy_signals.parquet")
    if not os.path.exists(path):
        return {"ticker": tk, "marks": [], "error": "anatomy_signals.parquet not built"}
    t = pq.read_table(path, columns=["ticker", "date", "v", "s", "rs"], filters=[("ticker", "==", tk)])
    df = t.to_pandas().sort_values("date").tail(max(1, min(int(limit), 20000)))
    marks = [{"date": str(r.date)[:10], "anat_v": (r.v or None), "anat_s": (None if r.s != r.s else int(r.s)),
              "anat_rs": bool(r.rs) if r.rs == r.rs else None} for r in df.itertuples()]
    return {"ticker": tk, "marks": marks}


@app.get("/api/anatomy-latest")
def api_anatomy_latest():
    """Whole-universe latest-bar Bottom-Anatomy verdict for the Ultra screener ▽△ column:
    {ticker: {v:'rev'|'cont', s:score, rs:bool}}. Server-cached 1h (batch ~2s)."""
    from bottom_anatomy import latest_anatomy_map
    m = dict(latest_anatomy_map())
    # LL💪🏆 / HL💪🏆 on the latest bar + LL within the last 5 bars (2026-10-22, user "LL💪🏆 daamate ultra screenershi").
    # Additive fields; tickers with an LL in the last 5 bars but no verdict today get an entry with v ''.
    try:
        from anat_hl import latest_map as _ll_latest
        for t, rec in _ll_latest().items():
            base = m.get(t)
            m[t] = {**(base or {"v": "", "s": None, "rs": None}), **rec}
    except Exception:
        log.debug("anat_hl latest_map skipped", exc_info=True)
    # 🧩 LS layer score (2026-10-23): additive ls / ls_pct / ls_date for the Ultra 🧩LS column.
    try:
        from layer_score import latest_map as _ls_latest
        for t, rec in _ls_latest().items():
            base = m.get(t)
            m[t] = {**(base or {"v": "", "s": None, "rs": None}), "ls": rec["ls"], "ls_pct": rec["ls_pct"], "ls_date": rec["date"],
                    **({"lsg": rec["lsg"], "lsg_pct": rec["lsg_pct"]} if "lsg" in rec else {})}
    except Exception:
        log.debug("layer_score latest_map skipped", exc_info=True)
    return m


@app.post("/api/studio/edge-refresh-intraday")
def api_edge_refresh_intraday():
    """Nightly, after the 1h / 15m stage (update_all.sh): drop the intraday loader copies, rebuild the hot
    edge frames and re-warm the 📐 MTF-EMA JSON, so intraday-derived flags exist on the newest bar
    (2026-10-23 stale-data audit). Synchronous, ~3-5 min."""
    import edge_replay as _ER
    out = _ER.refresh_after_intraday()
    try:
        from scan_cache import invalidate as _inv
        _inv()
    except Exception:
        pass
    try:
        from mtf_ema_scan import scan as _mtf_scan
        _m = _mtf_scan(use_cache_sec=0)
        out["mtf_ema_rows"] = _m.get("count") if isinstance(_m, dict) else None
    except Exception:
        log.exception("mtf_ema warm after intraday failed (non-fatal)")
    return out


@app.get("/api/layer-score-latest")
def api_layer_score_latest():
    """🧩 LS — {ticker: {ls, ls_pct, date}} for the latest scored session (Ultra column, 2026-10-23).
    One frozen model over physics + volume + T/Z/L layers; a RANKER under forward test LAYER_SCORE_FWD_V1."""
    from layer_score import latest_map
    return latest_map()


@app.get("/api/day1h/{ticker}")
def api_day1h(ticker: str, days: int = 45):
    """1D←1H decomposition for the '1D←1H' Superchart tab. Each recent DAY is broken
    into its 1H bars; every 1H bar carries its own TZ token + L-signal + WLNBB volume
    CLASS (W/L/N/B/VB from a BB(20,1) on the 1H volume series — the Pine 260711 logic,
    computed here since only the raw t_sig/z_sig/l_sig are stored). Read-only, additive."""
    import duckdb
    from collections import OrderedDict
    from datetime import timedelta
    from studio.db import tf_db_path
    tk = ticker.upper().strip()
    try:
        con = duckdb.connect(tf_db_path("1h"), read_only=True)
    except Exception as e:
        return {"ticker": tk, "days": [], "error": f"1h db: {e}"}
    try:
        # A bare `ORDER BY date DESC LIMIT` scans+sorts the 24.5M-row table (~seconds).
        # A date lower bound hits the (ticker,universe,date) index → instant. So first grab
        # the ticker's own max date (index-served), then window back generously (BB-20 warmup
        # + weekends/holidays), and read only that slice.
        mx = con.execute("SELECT max(date) FROM bars WHERE ticker = ?", [tk]).fetchone()[0]
        if mx is None:
            return {"ticker": tk, "days": []}
        cutoff = mx - timedelta(days=int(days) * 2 + 45)
        df = con.execute(
            """SELECT date, open, high, low, close, volume,
                      coalesce(t_sig,'') t, coalesce(z_sig,'') z, coalesce(l_sig,'') l
               FROM bars WHERE ticker = ? AND date >= ? ORDER BY date""",
            [tk, cutoff],
        ).fetchdf()
    finally:
        con.close()
    if df is None or len(df) == 0:
        return {"ticker": tk, "days": []}
    df = df.reset_index(drop=True)                       # already ascending by date
    vol = df["volume"].astype(float)
    basis = vol.rolling(20, min_periods=20).mean()
    sd = vol.rolling(20, min_periods=20).std(ddof=0)     # Pine ta.stdev = population
    vup, vlow, vmid = (basis + sd).to_numpy(), (basis - sd).to_numpy(), basis.to_numpy()
    voln = vol.to_numpy()

    def _vclass(i):
        b = vmid[i]
        if b != b:                                       # NaN warmup → N (neutral)
            return 2
        v = voln[i]
        if v < vlow[i]: return 0                         # W
        if v < vmid[i]: return 1                         # L
        if v < vup[i]:  return 2                         # N
        if v < (vup[i] + vmid[i]): return 3              # B
        return 4                                         # VB

    ds = df["date"].astype(str)
    dk = ds.str[:10]
    o = df["open"].astype(float).to_numpy(); c = df["close"].astype(float).to_numpy()
    hi = df["high"].astype(float).to_numpy(); lowv = df["low"].astype(float).to_numpy()
    t = df["t"].to_numpy(); z = df["z"].to_numpy(); ll = df["l"].to_numpy()

    # ── Bottom Anatomy Detector inputs (DEFINITION system, not a trade signal) ─────────
    # A bottom is a NESTED-absorption structure, not a single signal — 3 axes that repeat
    # fractally across TFs: LOCATION (held/tested floor, daily) · ABSORPTION (multi-TF Z
    # density, 1H+15m) · INTERNAL REVERSAL (low made early + close upper-range + Z→T flip).
    _ABSZ = ("Z1", "Z1G", "Z2", "Z2G", "Z5", "Z9", "Z10", "Z11")
    _ABSZ_SQL = "(" + ",".join("'" + _z + "'" for _z in _ABSZ) + ")"
    # LOCATION — daily held-floor + key-level (support tested ≥2×), from the daily DB.
    dmap: dict = {}
    try:
        ac = duckdb.connect(tf_db_path("1d"), read_only=True)
        ddf = ac.execute(
            """SELECT date, open, high, low, close FROM bars
               WHERE ticker=? AND close>=5 AND date >= ?
               QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY
                 CASE universe WHEN 'sp500' THEN 1 WHEN 'nasdaq' THEN 2
                               WHEN 'russell2k' THEN 3 ELSE 4 END)=1
               ORDER BY date""",
            [tk, str(cutoff)[:10]],
        ).fetchdf()
        ac.close()
        _dd = ddf["date"].astype(str).str[:10].to_numpy()
        _dh = ddf["high"].to_numpy(float); _dl = ddf["low"].to_numpy(float)
        _do = ddf["open"].to_numpy(float); _dc = ddf["close"].to_numpy(float)
        # 💪 RS-intact = close/SPY above its own EMA200 (quality dip vs structural knife) —
        # the discriminator that turns a structural bottom into a precise one (path-sim).
        # 2026-11-23 (Superchart causality audit, user: only what is known at the bar's close): the RS EMA200s used to be
        # seeded at the display window's cutoff (~145 bars of warm-up on the oldest days), so a day's 💪 / 🏆 changed as new
        # days arrived. Both now run over the ticker's FULL daily history (fixed origin) and are read back for the window.
        _Ld = _dd; _Lc = _dc
        try:
            ac3 = duckdb.connect(tf_db_path("1d"), read_only=True)
            _lf = ac3.execute(
                """SELECT substr(CAST(date AS VARCHAR),1,10) d, close FROM bars
                   WHERE ticker=? AND close>=5 AND date >= DATE '1990-01-01'
                   QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY
                     CASE universe WHEN 'sp500' THEN 1 WHEN 'nasdaq' THEN 2
                                   WHEN 'russell2k' THEN 3 ELSE 4 END)=1
                   ORDER BY date""", [tk]).fetchdf()
            ac3.close()
            if len(_lf) and set(_dd) <= set(_lf["d"]):
                _Ld = _lf["d"].to_numpy(); _Lc = _lf["close"].to_numpy(float)
        except Exception:
            pass
        _Lpos = {d: k for k, d in enumerate(_Ld)}
        _rsf = [False] * len(_dd)
        try:
            ac2 = duckdb.connect(tf_db_path("1d"), read_only=True)
            _spy = ac2.execute(
                "SELECT substr(CAST(date AS VARCHAR),1,10) d, close FROM bars "
                "WHERE ticker='SPY' AND date >= ? ORDER BY date", [str(_Ld[0])[:10]]).fetchdf()
            ac2.close()
            _spm = dict(zip(_spy["d"], _spy["close"].astype(float)))
            _a = 2.0 / 201.0; _prev = None; _cnt = 0; _Lrsf = [False] * len(_Ld)
            for i in range(len(_Ld)):
                _s = _spm.get(_Ld[i])
                if _s and _s > 0:
                    _rs = _Lc[i] / _s
                    _prev = _rs if _prev is None else _a * _rs + (1 - _a) * _prev
                    _cnt += 1
                    if _cnt >= 120 and _rs > _prev:
                        _Lrsf[i] = True
            _rsf = [_Lrsf[_Lpos[d]] for d in _dd]
        except Exception:
            pass
        # 🏆 sector RS (2026-10-22, ANAT_RS_QUAD_V1, user "ki daamate"): close / sector ETF above its
        # EWM-200 — the edges' 🏆RS formula, SPY fallback when the ticker has no sector. Shown beside
        # 💪 on the ▽△ chip: on ▽△ 🔻 bars VERIFY 2024-26 LEADER (🏆 only) +1.76 · BOTH +1.17 ·
        # NONE −0.41 · LAGGARD (💪 only) −1.05 pp; 2022-23 the split was weak (+0.39). Display only.
        _rss = [False] * len(_dd); _rs_bench = "SPY"
        try:
            import pandas as _pd2
            import numpy as np
            _et = _RS_S2E.get(_rs_sector_map().get(tk, ""), None)
            _bench = _rs_bench_series()
            _px_hist = None
            try:
                _px_hist = _pd2.read_parquet(os.path.join(os.path.dirname(__file__), "..", "data", "etf_px.parquet"))
                _px_hist.index = _px_hist.index.astype(str).str[:10]
            except Exception:
                pass
            _col = _et if (_et and ((_px_hist is not None and _et in _px_hist.columns) or _et in _bench)) else "SPY"
            _ser = _pd2.Series(dtype=float)
            if _px_hist is not None and _col in _px_hist.columns:
                _ser = _px_hist[_col].dropna()
            if _col in _bench:
                _live = _bench[_col]
                _ser = _pd2.concat([_ser[~_ser.index.isin(_live.index)], _live]).sort_index()
            _b = _pd2.Series(_Ld).map(_ser).to_numpy(float)
            with np.errstate(invalid="ignore", divide="ignore"):
                _ratio = _Lc / _b
            _ema = _pd2.Series(_ratio).ewm(span=200, adjust=False, min_periods=120).mean().to_numpy()
            _Lrss = [bool(_ratio[i] > _ema[i]) if (_ema[i] == _ema[i] and _ratio[i] == _ratio[i]) else False
                     for i in range(len(_Ld))]
            _rss = [_Lrss[_Lpos[d]] for d in _dd]
            _rs_bench = _col
        except Exception:
            pass
        for i in range(len(ddf)):
            if i < 25:
                dmap[_dd[i]] = {"held": False, "key": False, "rs": bool(_rsf[i]),
                                "rs_sec": bool(_rss[i]), "rs_bench": _rs_bench,
                                "up": bool(_dc[i] >= _do[i])}
                continue
            w_hi = float(_dh[i - 25:i].max()); w_lo = float(_dl[i - 25:i].min())
            rng = (w_hi - w_lo) / w_lo if w_lo > 0 else 9.0
            held = rng <= 0.35 and (_dl[i] - w_lo) / w_lo <= 0.06
            key = sum(1 for x in _dl[i - 25:i] if x <= w_lo * 1.01) >= 2
            pos = (_dc[i] - w_lo) / (w_hi - w_lo) if w_hi > w_lo else 0.5   # 0=low 1=high of 25b range
            dmap[_dd[i]] = {"held": bool(held), "key": bool(key), "pos": float(pos),
                            "rs": bool(_rsf[i]), "rs_sec": bool(_rss[i]), "rs_bench": _rs_bench,
                            "up": bool(_dc[i] >= _do[i])}
    except Exception:
        dmap = {}
    # ABSORPTION (fine layer) — 15m Z-code count per day.
    z15: dict = {}; t15hv: dict = {}
    try:
        mc = duckdb.connect(tf_db_path("15m"), read_only=True)
        m15 = mc.execute(
            f"""WITH r AS (SELECT substr(CAST(date AS VARCHAR),1,10) d, coalesce(t_sig,'') t,
                  coalesce(z_sig,'') z, volume,
                  row_number() OVER (PARTITION BY substr(CAST(date AS VARCHAR),1,10) ORDER BY date) rn,
                  count(*) OVER (PARTITION BY substr(CAST(date AS VARCHAR),1,10)) m,
                  avg(volume) OVER (ORDER BY date ROWS BETWEEN 20 PRECEDING AND CURRENT ROW) vm,
                  stddev_pop(volume) OVER (ORDER BY date ROWS BETWEEN 20 PRECEDING AND CURRENT ROW) vs
                FROM bars WHERE ticker=? AND date >= ?)
              SELECT d, sum(CASE WHEN z IN {_ABSZ_SQL} THEN 1 ELSE 0 END) z15,
                max(CASE WHEN rn>m-ceil(m/3.0) AND t LIKE 'T%' AND volume>vm+vs THEN 1 ELSE 0 END) t_close_hv
              FROM r GROUP BY d""",
            [tk, cutoff],
        ).fetchdf()
        mc.close()
        for r in m15.itertuples():
            z15[r.d] = r.z15
            t15hv[r.d] = r.t_close_hv
    except Exception:
        z15 = {}; t15hv = {}

    grouped = OrderedDict()
    for i in range(len(df)):
        grouped.setdefault(dk.iloc[i], []).append(i)
    out = []
    for day, idxs in grouped.items():
        fi, li = idxs[0], idxs[-1]
        hours = [{
            "t": ds.iloc[i][11:16],
            "tok": (t[i] or z[i] or "-"),
            "kind": ("T" if t[i] else "Z" if z[i] else "-"),
            "l": (ll[i] or ""),
            "up": bool(c[i] >= o[i]),
            "v": _vclass(i),
        } for i in idxs]
        day_hi = float(max(hi[i] for i in idxs)); day_lo = float(min(lowv[i] for i in idxs))
        day_c = float(c[li])
        # ── anatomy ──
        m = len(idxs)
        lows = [lowv[i] for i in idxs]
        low_pos = lows.index(min(lows))
        low_early = low_pos <= (m - 1) / 2.0
        close_upper = (day_c - day_lo) / (day_hi - day_lo) >= 0.5 if day_hi > day_lo else False
        third = max(1, m // 3)
        z_first = any(z[i] in _ABSZ for i in idxs[:third])
        t_last = any(str(t[i]).startswith("T") for i in idxs[-third:])
        z1h = sum(1 for i in idxs if z[i] in _ABSZ)
        t1h = sum(1 for i in idxs if str(t[i]).startswith("T"))
        # late hi-vol T-reversal (last-third 1H bar is a T-code on B/VB volume) — the
        # ONLY tell of a 🌀 shakeout/spring, since its daily bar closes weak (low-late).
        _lt = idxs[-max(1, m // 3):]
        # late hi-vol T-reversal on 1H OR 15m (AMD's spring fired on 15m, not 1H)
        t_close_hv = any(str(t[j]).startswith("T") and _vclass(j) >= 3 for j in _lt) or bool(t15hv.get(day, 0))
        down_day = day_c < o[fi]
        close_weak = (day_c - day_lo) / (day_hi - day_lo) <= 0.40 if day_hi > day_lo else False
        loc = dmap.get(day, {}); held = loc.get("held", False); key = loc.get("key", False)
        pos = loc.get("pos", 0.5); z15n = z15.get(day, 0)
        a_loc = int(held) + int(key)
        a_abs = (1 if z1h >= 1 else 0) + (1 if z1h >= 3 else 0) + (1 if z15n >= 4 else 0)
        a_rev = int(low_early) + int(close_upper) + int(z_first and t_last)
        # REVERSAL bottom = at a genuine floor (tight-coil held, OR low-in-range with a real
        # key/absorption) + intraday reversal. The low-in-range gate (pos<0.4) is what stops
        # every green up-trend pullback from lighting up as a "bottom".
        at_floor = held or (pos < 0.40 and (key or a_abs >= 2))
        if at_floor and a_abs >= 1 and a_rev >= 2:
            verdict = "rev"
        elif at_floor and down_day and close_weak and t_close_hv:
            verdict = "shake"  # 🌀 spring/terminal shakeout — weak close, late hi-vol T-reversal
        elif pos >= 0.6 and loc.get("up", False) and close_upper and t1h >= z1h and not held:
            verdict = "cont"   # markup continuation: upper-range, momentum, higher-low
        else:
            verdict = ""
        out.append({
            "date": day, "up": bool(c[li] >= o[fi]),
            "o": round(float(o[fi]), 2), "h": round(day_hi, 2),
            "l": round(day_lo, 2), "c": round(day_c, 2),
            "vol": float(sum(voln[i] for i in idxs)),      # daily volume (for the histogram)
            "hours": hours,
            "anat": {"v": verdict, "s": a_loc + a_abs + a_rev,
                     "loc": a_loc, "abs": a_abs, "rev": a_rev,
                     "rs": bool(loc.get("rs", False)),
                     "rs_sec": bool(loc.get("rs_sec", False)), "rs_bench": loc.get("rs_bench", "SPY")},
        })
    return {"ticker": tk, "days": out[-int(days):]}


@app.get("/api/atr-forecast/{ticker}")
def api_atr_forecast(ticker: str):
    """ATR-based time-to-target forecast (2026-07-26): given a ticker's current ATR%, the
    OOS-calibrated (TRAIN≈TEST) days & hit-rate to reach +10/+25% (targets) and −10/−20%
    (stops). The real price↔time law is volatility-driven (cup/AM-GM/parabola shape = noise;
    signal STATE only +4pp). For stop-distance / time-stop / expectation, NOT a buy signal."""
    try:
        from atr_forecast import forecast_ticker
        return forecast_ticker(ticker)
    except Exception as e:
        log.exception("atr-forecast failed")
        return {"error": str(e)}


_BAR_SIGNALS_WARMUP = 600   # extra history bars computed but not returned (EMA200 weight of seed ≈ e^-6)


from duck_reuse import reuse_connections as _reuse_duck_connections   # noqa: E402  (2026-12-10: one DuckDB connection per file per call)


@_reuse_duck_connections
def api_bar_signals(ticker: str, tf: str = "1d", bars: int = 150, universe: str = "sp500",
                    _df=None, _last_only=False):
    """Per-bar signal matrix for SuperChart view.

    `_df` (optional): a pre-built OHLCV DataFrame (UTC DatetimeIndex, cols
    open/high/low/close/volume — same schema as fetch_ohlcv). When provided,
    the Massive fetch is skipped and signals are computed on the given frame.
    Used by the hybrid Preview scan (DB history + today's live forming bar).

    `_last_only` (optional): when True, the vectorised engines still run over the
    full series (so all rolling context is correct), but ONLY the LAST bar's
    output dict is assembled. This skips the ~80k pandas row-lookups the per-bar
    assembly loop does for every historical bar — ~5× faster — which makes the
    universe-scale Preview scan viable. Returns a 1-element list.
    """
    import pandas as pd
    import numpy as np
    from turbo_engine import _calc_turbo_score
    try:
        from profile_playbook import compute_profile_playbook_for_row as _pf_compute
        _pf_ok = True
    except Exception:
        _pf_ok = False

    # Warm-up (2026-10-09): the engines are recursive/rolling (EMA200 → P66/D66, EMA89 → P89/D89,
    # Wilder RSI, volume buckets, line5…), so computing on exactly the `bars` shown left the oldest
    # displayed bars un-converged — on a 300-bar Superchart RSI was wrong on all of the first 60 bars
    # and P/D codes differed from `bars` until the very end (AMD 2026-03-20: EMA200 203.38 vs 193.66
    # → a phantom D66). Fetch _BAR_SIGNALS_WARMUP extra bars, compute on all, return the last `bars`.
    # Not applied to a caller-supplied _df or the _last_only Preview scan (they own their window).
    _warm = 0 if (_df is not None or _last_only) else _BAR_SIGNALS_WARMUP
    try:
        df = _df if _df is not None else fetch_ohlcv(ticker, interval=tf, bars=bars + _warm)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

    # Run all per-bar engines via the shared orchestrator, then unpack into the
    # same local names the rest of this function already uses (downstream code
    # unchanged → no behavioural difference).
    _eng = compute_all_signals(df, ticker, tf)
    sig_df       = _eng.sig_df
    wlnbb        = _eng.wlnbb
    f_sigs       = _eng.f_sigs
    fly_sigs     = _eng.fly_sigs
    g_sigs       = _eng.g_sigs
    b_sigs       = _eng.b_sigs
    combo_df     = _eng.combo_df
    vabs         = _eng.vabs
    wick         = _eng.wick
    ultra260     = _eng.ultra260
    ultraV2      = _eng.ultraV2
    tz_state_ser = _eng.tz_state_ser
    tz_state_prev = tz_state_ser.shift(1, fill_value=0).astype(int)

    # ── 260523 per-bar signals (AD / WYC / PREBREAK / Pullback / Swing) ──────
    # Compute via the canonical pipeline (same as stock_stat) so chips in
    # Superchart match what ULTRA's Signals column shows.
    try:
        from analyzers.tz_wlnbb.signal_extraction import compute_signals_for_ticker
        _wy523_df = compute_signals_for_ticker(df.copy(), universe=universe)
    except Exception as _wy_exc:
        log.warning("260523 compute failed for %s: %s", ticker, _wy_exc)
        _wy523_df = None

    def _wy523_arr(col: str, default=False):
        if _wy523_df is None or col not in _wy523_df.columns:
            return [default] * len(df)
        return _wy523_df[col].tolist()

    # ── 260529 Wyckoff V2 (w2) + structure triggers (wt) — Superchart WYCK row,
    # syncs with ULTRA's "Wyckoff cycle" chips. Live-computed per bar. ──────────
    try:
        from wyckoff_v2_engine import compute_wyckoff_v2
        _w2_df = compute_wyckoff_v2(df.copy())
    except Exception:
        _w2_df = None
    try:
        from wyckoff_trig_engine import compute_wyckoff_trig
        _wt_df = compute_wyckoff_trig(df.copy())
    except Exception:
        _wt_df = None

    def _eng_arr(_d, col):
        return _d[col].tolist() if (_d is not None and col in _d.columns) else [0] * len(df)
    _w2_sc, _w2_ar, _w2_st = _eng_arr(_w2_df, "w2_sc"), _eng_arr(_w2_df, "w2_ar"), _eng_arr(_w2_df, "w2_st")
    _w2_spr, _w2_sos2, _w2_jac = _eng_arr(_w2_df, "w2_spring"), _eng_arr(_w2_df, "w2_sos"), _eng_arr(_w2_df, "w2_jac")
    _w2_lps, _w2_evr = _eng_arr(_w2_df, "w2_lps"), _eng_arr(_w2_df, "w2_evr")
    _w2_acc, _w2_brk = _eng_arr(_w2_df, "w2_accum"), _eng_arr(_w2_df, "w2_break")   # 2026-10-07: V4 ACC/BRK keys
    _wt_spr, _wt_sos, _wt_lps, _wt_evr = (_eng_arr(_wt_df, "wt_spring"), _eng_arr(_wt_df, "wt_sos"),
                                          _eng_arr(_wt_df, "wt_lps"), _eng_arr(_wt_df, "wt_evr"))
    # PREBREAK extra sub-signals (already computed in _wy523_df, just not emitted)
    _pb_pp_rtv_arr      = _wy523_arr("pb_pp_rtv", False)
    _pb_fly_cd_c_arr    = _wy523_arr("pb_fly_cd_c", False)
    _pb_follow_arr      = _wy523_arr("pb_follow_confirm", False)

    _ad_fresh_arr        = _wy523_arr("ad_fresh", False)
    _ad_cluster_arr      = _wy523_arr("ad_cluster", False)
    _wyc_phase_arr       = _wy523_arr("wyc_phase", "")
    _wyc_spring_arr      = _wy523_arr("wyc_spring", False)
    _wyc_sos_arr         = _wy523_arr("wyc_sos", False)
    _wyc_in_tr_arr       = _wy523_arr("wyc_in_tr", False)
    _wyc_sow_arr         = _wy523_arr("wyc_sow", False)
    _prebreak_prime_arr  = _wy523_arr("prebreak_prime", False)
    _prebreak_ready_arr  = _wy523_arr("prebreak_ready", False)
    _prebreak_watch_arr  = _wy523_arr("prebreak_watch", False)
    _pb_lvbo_arr         = _wy523_arr("pb_lvbo", False)
    _pb_wvf_confirm_arr  = _wy523_arr("pb_wvf_confirm", False)
    _pb_stop_cause_arr   = _wy523_arr("pb_stop_cause", False)
    _pb_macro_pen_arr    = _wy523_arr("pb_macro_penalty", False)
    _swing_type_arr      = _wy523_arr("swing_type", "")
    _swing_prev_arr      = _wy523_arr("swing_ret_from_prev", None)
    # swing chips on the CONFIRMATION bar (pivot + 3), with the LL·sHL / HH·sLH structure suffix (user 2026-11-01)
    try:
        from analyzers.tz_wlnbb.swing_classifier import confirmed_swing_chips as _sw_conf_fn, number_swings as _sw_num_fn
        _swing_conf_arr = _sw_conf_fn(_wy523_df) if _wy523_df is not None else [None] * len(df)
        # HL n since the last LL / LH n since the last HH, known at each bar (user 2026-12-09) — 🔺P(HL) shows HL{n+1}
        _hl_run_arr, _lh_run_arr = _sw_num_fn(_swing_conf_arr)
    except Exception as _e:
        log.warning("bar_signals: confirmed swing chips failed for %s: %s", ticker, _e)
        _swing_conf_arr = [None] * len(df)
        _hl_run_arr = _lh_run_arr = [None] * len(df)
    _bar_dates = [int(t.timestamp()) if tf in ("4h", "1h", "30m", "15m") else str(t)[:10] for t in df.index]

    # GOG engine — provides SETUP, GOG_TIER, CONTEXT, GOG_SCORE per bar
    try:
        from gog_engine import compute_gog_signals as _compute_gog
        gog_result = _compute_gog(df, wlnbb, sig_df, f_sigs, vabs, ultra260, ultraV2, combo_df)
        gog_setup_ser   = gog_result.get("SETUP",    pd.Series("",  index=df.index))
        gog_tier_ser    = gog_result.get("GOG_TIER", pd.Series("",  index=df.index))
        gog_context_ser = gog_result.get("CONTEXT",  pd.Series("",  index=df.index))
        gog_score_ser      = gog_result.get("GOG_SCORE",    pd.Series(0.0, index=df.index))
        gog_all_sig_ser    = gog_result.get("ALL_SIGNALS",  pd.Series("",  index=df.index))
        _gog_ok = True
    except Exception:
        gog_setup_ser      = pd.Series("",  index=df.index)
        gog_tier_ser       = pd.Series("",  index=df.index)
        gog_context_ser    = pd.Series("",  index=df.index)
        gog_score_ser      = pd.Series(0.0, index=df.index)
        gog_all_sig_ser    = pd.Series("",  index=df.index)
        _gog_ok = False

    # seq_bcont vectorized from bc column
    try:
        _bc = sig_df["bc"].fillna(0).astype(int) if not sig_df.empty else pd.Series(0, index=df.index)
        _bc_p1 = _bc.shift(1, fill_value=0).astype(int)
        _bc_p2 = _bc.shift(2, fill_value=0).astype(int)
        seq_bcont_ser = (
            (_bc_p2.isin([5, 3, 6, 4, 7]) & (_bc == 1)) |
            (_bc_p1.isin([9, 10, 11])      & (_bc.isin([1, 2]))) |
            (_bc_p1.isin([1, 4, 9])        & (_bc == 2))
        ).astype(int)
    except Exception:
        seq_bcont_ser = pd.Series(0, index=df.index)

    # VA — volume ATR crossover (vol/sma20 crosses above 2.0)
    try:
        _avg20 = df["volume"].rolling(20, min_periods=1).mean()
        _vr    = (df["volume"] / _avg20.replace(0, np.nan)).fillna(0)
        va_ser = ((_vr > 2.0) & (_vr.shift(1, fill_value=0) <= 2.0)).astype(int)
    except Exception:
        va_ser = pd.Series(0, index=df.index)

    # Vol spike ratio (current bar vs previous bar)
    vol_prev  = df["volume"].shift(1)
    vol_ratio = (df["volume"] / vol_prev.replace(0, np.nan)).fillna(0)

    isIntraday = tf in ("4h", "1h", "30m", "15m")

    # RTB v4 — per-bar sequential state
    try:
        from rtb_engine import calc_rtb_v4 as _rtb_v4
        _rtb_ok = True
    except Exception:
        _rtb_ok = False
    _rtb_prev_phase    = "0"
    _rtb_prev_age      = 0
    _rtb_soft_streak   = 0
    _rtb_pending_phase = ""
    _rtb_pending_count = 0
    _rtb_history: list = []   # chronological sig_rows (oldest first)

    # BETA Score engine
    try:
        from beta_engine import calc_beta_score as _calc_beta_score
        _beta_ok = True
    except Exception:
        _beta_ok = False
    _beta_history: list = []   # chronological T/Z dicts (oldest first)
    _ultra_score_history: list = []   # chronological ultra_score floats (oldest first)

    # Per-bar rolling history for bear-to-bull sequence scoring (most-recent-first)
    _pf_bar_history: list = []  # list of Set[str], [1_bar_ago, 2_bars_ago, ...]

    # ── Pine 260520/260521: precompute ATR + bar_line5 for shape fields
    try:
        from analyzers.tz_wlnbb.signal_logic import compute_bar_shape_fields as _bar_shape_fn
        from analyzers.tz_wlnbb.signal_extraction import compute_line5 as _compute_line5
        _prev_c_arr = df["close"].shift(1)
        _tr_arr = pd.concat([
            df["high"] - df["low"],
            (df["high"] - _prev_c_arr).abs(),
            (df["low"]  - _prev_c_arr).abs(),
        ], axis=1).max(axis=1)
        _atr_arr = _tr_arr.ewm(alpha=1.0 / 14.0, adjust=False).mean()
        _line5_df = df.copy()
        _compute_line5(_line5_df)
        _line5_arr = _line5_df["bar_line5"].tolist()
    except Exception:
        _bar_shape_fn = None
        _atr_arr = None
        _line5_arr = None

    # ── EMA for PRICE_GT_* / PRICE_LT_* + D/P family ────────────────────────
    try:
        _ema9   = df["close"].ewm(span=9,   adjust=False).mean()
        _ema20  = df["close"].ewm(span=20,  adjust=False).mean()
        _ema34  = df["close"].ewm(span=34,  adjust=False).mean()
        _ema50  = df["close"].ewm(span=50,  adjust=False).mean()
        _ema89  = df["close"].ewm(span=89,  adjust=False).mean()
        _ema200 = df["close"].ewm(span=200, adjust=False).mean()
    except Exception:
        _ema9 = _ema20 = _ema34 = _ema50 = _ema89 = _ema200 = pd.Series(0.0, index=df.index)

    # ── D-family (PREDN) and P66/P55 (PREUP) — vectorized ────────────────────
    try:
        _o = df["open"]; _c = df["close"]
        _drop9  = (_o > _ema9)   & (_c < _ema9)
        _drop20 = (_o > _ema20)  & (_c < _ema20)
        _drop34 = (_o > _ema34)  & (_c < _ema34)
        _drop50 = (_o > _ema50)  & (_c < _ema50)
        _drop89 = (_o > _ema89)  & (_c < _ema89)
        _drop200= (_o > _ema200) & (_c < _ema200)
        _d66_ser = _drop200 & (_drop89 | _drop50 | _drop34 | _drop20 | _drop9)
        _d55_ser = _drop89  & (_drop200| _drop50 | _drop34 | _drop20 | _drop9)
        _d89_ser = _drop89
        _d3_ser  = _drop9 & _drop20 & _drop50
        _d2_ser  = _drop9 & _drop20
        _d50_ser = _drop50
        _cross9  = (_o < _ema9)   & (_c > _ema9)
        _cross20 = (_o < _ema20)  & (_c > _ema20)
        _cross34 = (_o < _ema34)  & (_c > _ema34)
        _cross50 = (_o < _ema50)  & (_c > _ema50)
        _cross89 = (_o < _ema89)  & (_c > _ema89)
        _cross200= (_o < _ema200) & (_c > _ema200)
        _p66_ser = _cross200 & (_cross89 | _cross50 | _cross34 | _cross20 | _cross9)
        _p55_ser = _cross89  & (_cross200| _cross50 | _cross34 | _cross20 | _cross9)
    except Exception:
        _d66_ser = _d55_ser = _d89_ser = _d3_ser = _d2_ser = _d50_ser = \
        _p66_ser = _p55_ser = pd.Series(False, index=df.index)

    # ── U1–U9 / DN1–DN9 (2026-10-09) — EMA cross graded by the EMA stack, ema_ub.py. Additive to the
    # P/D family above; the DB copy is bars.u_sig / bars.dn_sig (studio/ub_backfill.py, full history).
    try:
        from ema_ub import ub_codes as _ub_codes
        _u_arr, _dn_arr, _un_arr, _dnn_arr, _ube_arr = _ub_codes(
            df["open"].to_numpy(float), df["close"].to_numpy(float),
            {9: _ema9.to_numpy(), 20: _ema20.to_numpy(), 50: _ema50.to_numpy(),
             89: _ema89.to_numpy(), 200: _ema200.to_numpy()},
            np.arange(len(df)), counts=True)
    except Exception:
        _u_arr = _dn_arr = np.full(len(df), "", dtype=object)
        _un_arr = _dnn_arr = _ube_arr = np.zeros(len(df), dtype=int)

    # ── CISD engine ───────────────────────────────────────────────────────────
    try:
        from cisd_engine import compute_cisd as _compute_cisd
        _cisd_df = _compute_cisd(df)
    except Exception:
        _cisd_df = pd.DataFrame()

    # ── PARA engine (series mode) ─────────────────────────────────────────────
    try:
        from para_engine import compute_para_series as _compute_para_series
        _para_df = _compute_para_series(df, is_daily=(tf == "1d"))
    except Exception:
        _para_df = None

    # ── Delta engine ──────────────────────────────────────────────────────────
    try:
        from delta_engine import compute_delta as _compute_delta
        _delta_df = _compute_delta(df)
    except Exception:
        _delta_df = pd.DataFrame()

    result = []

    # Preview scan only needs the latest bar; assembling the per-bar dict for
    # every historical bar is the dominant cost (~80k pandas row-lookups/ticker).
    # We still assemble a short TAIL (last 12 bars) so the loop-accumulated
    # cross-bar state — _ultra_score_history (rolling_score_max_5d decay bonus),
    # etc. — is correctly seeded for the final bar, matching the full computation.
    _TAIL = 12
    _loop_indices = (range(max(0, len(df) - _TAIL), len(df)) if (_last_only and len(df) > 0)
                     else range(len(df)))
    # perf (2026-07-03): cache each read-frame's columns as numpy arrays ONCE.
    # _b was `frame.iloc[i][col]` — every call rebuilt the whole row Series (pandas
    # fast_xs, O(ncols)), and _b fires ~83×/bar across 11 frames → the entire cost of
    # api_bar_signals (2.5M fast_xs calls, ~84% of runtime). Now O(1) numpy scalar reads.
    _arr_cache: dict = {}

    def _cols(frame):
        key = id(frame)
        cc = _arr_cache.get(key)
        if cc is None:
            cc = {} if (frame is None or getattr(frame, "empty", True)) \
                else {c: frame[c].to_numpy() for c in frame.columns}
            _arr_cache[key] = cc
        return cc

    for i in _loop_indices:
        row = df.iloc[i]
        ts  = df.index[i]
        date_val = int(ts.timestamp()) if isIntraday else str(ts)[:10]

        def _b(frame, col, _i=i):
            cc = _cols(frame)
            if not cc or col not in cc:
                return False
            return bool(cc[col][_i])

        # T/Z signal name
        tz = ""
        if not sig_df.empty and "sig_id" in sig_df.columns:
            if int(sig_df.iloc[i]["sig_id"]) > 0:
                tz = str(sig_df.iloc[i].get("sig_name", ""))

        # L / FRI / BLUE / BO / BX / BE / RL / RH / CCI signals
        l_map = [
            ("L34", "L34"), ("L43", "L43"), ("L64", "L64"), ("L22", "L22"),
            ("L555", "L555"), ("ONLY_L2L4", "L2L4"),
            ("FRI34", "FRI34"), ("FRI43", "FRI43"), ("FRI64", "FRI64"),
            ("BLUE", "BL"), ("CCI_READY", "CCI"),
            ("CCI_0_RETEST_OK", "CCI0R"), ("CCI_BLUE_TURN", "CCIB"),
            ("BO_UP", "BO↑"), ("BO_DN", "BO↓"),
            ("BX_UP", "BX↑"), ("BX_DN", "BX↓"),
            ("BE_UP", "BE↑"), ("BE_DN", "BE↓"),
            ("FUCHSIA_RL", "RL"), ("FUCHSIA_RH", "RH"), ("PRE_PUMP", "PP"),
        ]
        l_list = [lbl for col, lbl in l_map if _b(wlnbb, col)]

        # F signals
        f_list = [f"F{n}" for n in range(1, 12) if _b(f_sigs, f"f{n}")]

        # FLY — show strongest only
        fly_list = []
        for col, lbl in [("fly_abcd", "FLY"), ("fly_cd", "FLY-CD"),
                          ("fly_bd", "FLY-BD"), ("fly_ad", "FLY-AD")]:
            if _b(fly_sigs, col):
                fly_list.append(lbl)
                break

        # G signals
        g_list = [f"G{n}" for n in [1, 2, 4, 6, 11] if _b(g_sigs, f"g{n}")]

        # B signals
        b_list = [f"B{n}" for n in range(1, 12) if _b(b_sigs, f"b{n}")]

        # Combo signals
        combo_map = [
            ("rocket", "ROCKET"), ("buy_2809", "BUY"), ("sig3g", "3G"),
            ("bb_brk", "BB↑"), ("rtv", "RTV"),
            ("preup3", "P3"), ("preup2", "P2"), ("preup50", "P50"), ("preup89", "P89"),
            ("hilo_buy", "HILO↑"), ("hilo_sell", "HILO↓"),
            ("bias_up", "↑BIAS"), ("bias_down", "↓BIAS"),
            ("cons_atr", "CONS"), ("um_2809", "UM"), ("svs_2809", "SVS"),
            ("conso_2809", "CONSO"),
        ]
        combo_list = [lbl for col, lbl in combo_map if _b(combo_df, col)]

        # Vol spike
        vr = float(vol_ratio.iloc[i])
        vol_list = []
        if vr >= 20: vol_list.append("20×")
        elif vr >= 10: vol_list.append("10×")
        elif vr >= 5:  vol_list.append("5×")

        # VABS signals
        vabs_map = [
            ("best_sig", "BEST★"), ("strong_sig", "STRONG"),
            ("vbo_up", "VBO↑"), ("vbo_dn", "VBO↓"),
            ("ns", "NS"), ("nd", "ND"), ("sc", "SC"), ("bc", "BC"),
            ("sq", "SQ"), ("abs_sig", "ABS"), ("climb_sig", "CLM"), ("load_sig", "LOAD"),
        ]
        vabs_list = [lbl for col, lbl in vabs_map if _b(vabs, col)]

        # Wick signals
        wick_map = [
            ("WICK_BULL_CONFIRM", "WC↑"), ("WICK_BEAR_CONFIRM", "WC↓"),
            ("WICK_BULL_PATTERN", "WP↑"), ("WICK_BEAR_PATTERN", "WP↓"),
        ]
        wick_list = [lbl for col, lbl in wick_map if _b(wick, col)]

        # ULTRA v2 signals
        ultra_map = [
            ("best_long", "BEST↑"), ("fbo_bull", "FBO↑"), ("fbo_bear", "FBO↓"),
            ("eb_bull", "EB↑"), ("eb_bear", "EB↓"),
            ("bf_buy", "4BF"), ("bf_sell", "4BF↓"),
            ("ultra_3up", "3↑"),
        ]
        ultra_list = [lbl for col, lbl in ultra_map if _b(ultraV2, col)]
        if _b(ultra260, "sig_l88"):       ultra_list.append("L88")
        elif _b(ultra260, "sig_260308"):  ultra_list.append("260308")

        # Turbo score per bar — same formula as Turbo scanner
        tz_s = ""
        if not sig_df.empty and "sig_id" in sig_df.columns:
            tz_s = str(sig_df.iloc[i].get("sig_name", ""))
        is_bull_bar = not sig_df.empty and bool(sig_df.iloc[i].get("is_bull", False))
        sig_row = {
            # Backbone
            "conso_2809":  _b(combo_df, "conso_2809"),
            "tz_bull":     is_bull_bar,
            "bf_buy":      _b(ultraV2, "bf_buy"),
            # Volume / accum
            "abs_sig":     _b(vabs, "abs_sig"),
            "climb_sig":   _b(vabs, "climb_sig"),
            "load_sig":    _b(vabs, "load_sig"),
            "vbo_up":      _b(vabs, "vbo_up"),
            "ns":          _b(vabs, "ns"),
            "sq":          _b(vabs, "sq"),
            "sc":          _b(vabs, "sc"),
            "svs_2809":    _b(combo_df, "svs_2809"),
            "um_2809":     _b(combo_df, "um_2809"),
            "sig_l88":     _b(ultra260, "sig_l88"),
            "sig_260308":  _b(ultra260, "sig_260308"),
            # Breakout
            "fbo_bull":    _b(ultraV2, "fbo_bull"),
            "eb_bull":     _b(ultraV2, "eb_bull"),
            "ultra_3up":   _b(ultraV2, "ultra_3up"),
            "bo_up":       _b(wlnbb, "BO_UP"),
            "bx_up":       _b(wlnbb, "BX_UP"),
            "be_up":       _b(wlnbb, "BE_UP"),
            # Combo / momentum (+ stateful: cd/ca/cw/seq_bcont/va)
            "rocket":      _b(combo_df, "rocket"),
            "buy_2809":    _b(combo_df, "buy_2809"),
            "sig3g":       _b(combo_df, "sig3g"),
            "rtv":         _b(combo_df, "rtv"),
            "hilo_buy":    _b(combo_df, "hilo_buy"),
            "atr_brk":     _b(combo_df, "atr_brk"),
            "bb_brk":      _b(combo_df, "bb_brk"),
            "seq_bcont":   bool(seq_bcont_ser.iloc[i]),
            "va":          bool(va_ser.iloc[i]),
            # cd/ca/cw from tz_state + any B signal
            "cd": bool(int(tz_state_ser.iloc[i]) == 3 and
                       any(_b(b_sigs, f"b{n}") for n in range(1, 12))),
            "ca": bool(int(tz_state_ser.iloc[i]) == 2 and
                       any(_b(b_sigs, f"b{n}") for n in range(1, 12))),
            "cw": bool(int(tz_state_ser.iloc[i]) == 1 and
                       any(_b(b_sigs, f"b{n}") for n in range(1, 12))),
            # L-structure / trend
            "tz_sig":        tz_s,
            "tz_bull_flip":  bool(int(tz_state_ser.iloc[i]) == 3 and
                                  int(tz_state_prev.iloc[i]) != 3),
            "tz_attempt":    bool(int(tz_state_ser.iloc[i]) == 2 and
                                  int(tz_state_prev.iloc[i]) != 2),
            "tz_weak_bull":  bool(int(tz_state_ser.iloc[i]) == 1 and
                                  int(tz_state_prev.iloc[i]) == 0 and
                                  float(df["close"].iloc[i]) > float(df["open"].iloc[i])),
            "fri34":       _b(wlnbb, "FRI34"),
            "fri43":       _b(wlnbb, "FRI43"),
            "l34":         _b(wlnbb, "L34"),
            "l43":         _b(wlnbb, "L43"),
            "blue":        _b(wlnbb, "BLUE"),
            "cci_ready":   _b(wlnbb, "CCI_READY"),
            "fuchsia_rl":  _b(wlnbb, "FUCHSIA_RL"),
            # EMA cross / preup
            "preup89":     _b(combo_df, "preup89"),
            "preup3":      _b(combo_df, "preup3"),
            "preup2":      _b(combo_df, "preup2"),
            # G signals
            "g1":  _b(g_sigs, "g1"),
            "g2":  _b(g_sigs, "g2"),
            "g4":  _b(g_sigs, "g4"),
            "g6":  _b(g_sigs, "g6"),
            "g11": _b(g_sigs, "g11"),
            # Wick context
            "x2g_wick":  _b(wick, "x2g_wick"),
            "x2_wick":   _b(wick, "x2_wick"),
            "x1g_wick":  _b(wick, "x1g_wick"),
            "x1_wick":   _b(wick, "x1_wick"),
            "x3_wick":   _b(wick, "x3_wick"),
            "wick_bull": _b(wick, "WICK_BULL_CONFIRM"),
            # FLY context
            "fly_abcd": _b(fly_sigs, "fly_abcd"),
            "fly_cd":   _b(fly_sigs, "fly_cd"),
            "fly_bd":   _b(fly_sigs, "fly_bd"),
            "fly_ad":   _b(fly_sigs, "fly_ad"),
            # Vol spike context
            "vol_spike_10x": float(vol_ratio.iloc[i]) >= 10,
            # ── Additional flags for canonical sub-score computation ────────
            # F-signal entries (CLEAN_ENTRY_SCORE + BETA Score)
            "f1":  _b(f_sigs, "f1"),
            "f2":  _b(f_sigs, "f2"),
            "f3":  _b(f_sigs, "f3"),
            "f4":  _b(f_sigs, "f4"),
            "f5":  _b(f_sigs, "f5"),
            "f6":  _b(f_sigs, "f6"),
            "f7":  _b(f_sigs, "f7"),
            "f8":  _b(f_sigs, "f8"),
            "f9":  _b(f_sigs, "f9"),
            "f10": _b(f_sigs, "f10"),
            "f11": _b(f_sigs, "f11"),
            # B-signal breakout confirms (CLEAN_ENTRY_SCORE)
            "b6":  _b(b_sigs, "b6"),
            "b8":  _b(b_sigs, "b8"),
            # Bear / risk signals (HARD_BEAR_SCORE)
            "fbo_bear":   _b(ultraV2, "fbo_bear"),
            "eb_bear":    _b(ultraV2, "eb_bear"),
            "bo_dn":      _b(wlnbb, "BO_DN"),
            "bx_dn":      _b(wlnbb, "BX_DN"),
            "fuchsia_rh": _b(wlnbb, "FUCHSIA_RH"),
        }
        # ── Canonical scoring — single call for all score columns ──────────
        canonical = compute_canonical_score(sig_row)
        turbo_score_val = canonical["turbo_score"]

        vol_bkt = ""
        if not wlnbb.empty and "vol_bucket" in wlnbb.columns:
            vol_bkt = str(wlnbb.iloc[i]["vol_bucket"])

        # RSI and CCI (from wlnbb)
        rsi_val = None
        cci_val = None
        if not wlnbb.empty:
            if "rsi" in wlnbb.columns:
                rsi_val = float(wlnbb.iloc[i]["rsi"])
            if "cci_sma" in wlnbb.columns:
                cci_val = float(wlnbb.iloc[i]["cci_sma"])

        # Profile enrichment per bar — unified function with rolling history
        _pf_result: dict = {}
        if _pf_ok:
            try:
                _bar_proxy = {
                    "close": float(row["close"]),
                    "combo": combo_list, "vabs": vabs_list,
                    "l": l_list, "f": f_list, "fly": fly_list,
                    "g": g_list, "b": b_list, "ultra": ultra_list,
                    "vol": vol_list, "wick": wick_list, "tz": tz_s,
                }
                _pf_result = _pf_compute(
                    _bar_proxy, universe, history_context=_pf_bar_history[:5]
                )
                _pf_bar_history.insert(0, set(_pf_result["active_signals"]))
                if len(_pf_bar_history) > 5:
                    _pf_bar_history.pop()
            except Exception:
                pass

        # RTB v4 per-bar
        rtb_phase_val      = ""
        rtb_total_val      = 0.0
        rtb_transition_val = ""
        rtb_build_val      = 0.0
        rtb_turn_val       = 0.0
        rtb_ready_val      = 0.0
        rtb_late_val       = 0.0
        rtb_bonus3_val     = 0.0
        dbg_context_ready_val        = False
        dbg_t4_ctx_val               = False
        dbg_t6_ctx_val               = False
        dbg_t4t6_activation_plus_val = False
        dbg_launch_cluster_count_val = 0
        dbg_pending_phase_val        = ""
        dbg_pending_phase_count_val  = 0
        if _rtb_ok:
            try:
                _sr = dict(sig_row,
                           close=float(row["close"]),
                           open=float(row["open"]),
                           high=float(row["high"]),
                           vol_bucket=vol_bkt)
                # history: most-recent-first (history[0] = 1 bar ago)
                _hist = list(reversed(_rtb_history[-5:]))
                _res  = _rtb_v4(_sr, _hist, _rtb_prev_phase, _rtb_prev_age,
                                _rtb_soft_streak, _rtb_pending_phase, _rtb_pending_count)
                rtb_phase_val      = _res["rtb_phase"]
                rtb_total_val      = round(float(_res["rtb_total"]), 1)
                rtb_transition_val = _res["rtb_transition"]
                rtb_build_val      = round(float(_res["rtb_build"]),  1)
                rtb_turn_val       = round(float(_res["rtb_turn"]),   1)
                rtb_ready_val      = round(float(_res["rtb_ready"]),  1)
                rtb_late_val       = round(float(_res["rtb_late"]),   1)
                rtb_bonus3_val     = round(float(_res["rtb_bonus3"]), 1)
                dbg_context_ready_val        = bool(_res["dbg_context_ready"])
                dbg_t4_ctx_val               = bool(_res["dbg_t4_ctx"])
                dbg_t6_ctx_val               = bool(_res["dbg_t6_ctx"])
                dbg_t4t6_activation_plus_val = bool(_res["dbg_t4t6_activation_plus"])
                dbg_launch_cluster_count_val = int(_res["dbg_launch_cluster_count"])
                dbg_pending_phase_val        = _res["dbg_pending_phase"]
                dbg_pending_phase_count_val  = int(_res["dbg_pending_phase_count"])
                _rtb_prev_phase    = rtb_phase_val
                _rtb_prev_age      = _res["rtb_phase_age"]
                _rtb_soft_streak   = _res["_soft_streak"]
                _rtb_pending_phase = _res["_pending_phase"]
                _rtb_pending_count = _res["_pending_phase_count"]
                _rtb_history.append(_sr)
            except Exception:
                pass

        # BETA Score — called after RTB + profile playbook are resolved
        _beta_result = {"beta_score": 0, "beta_raw": 0, "beta_setup": 0,
                        "beta_momentum": 0, "beta_excess": 0,
                        "beta_zone": "NEUTRAL", "beta_auto_buy": False}
        if _beta_ok:
            try:
                _beta_row = dict(sig_row,
                                 rtb_total=rtb_total_val,
                                 rtb_phase=rtb_phase_val,
                                 sweet_spot_active=int(_pf_result.get("sweet_spot_active", False)),
                                 bear_to_bull_confirmed=int(_pf_result.get("bear_to_bull_confirmed", 0)),
                                 profile_category=_pf_result.get("profile_category", "WATCH"),
                                 profile_score=_pf_result.get("profile_score", 0),
                                 CLEAN_ENTRY_SCORE=canonical["CLEAN_ENTRY_SCORE"],
                                 ROCKET_SCORE=canonical["ROCKET_SCORE"],
                                 FINAL_REGIME=canonical["FINAL_REGIME"],
                                 rsi=rsi_val or 50.0,
                                 VOL=" ".join(vol_list),
                                 T=tz_s if tz_s.startswith("T") else "",
                                 Z=tz_s if tz_s.startswith("Z") else "")
                _beta_hist = list(reversed(_beta_history[-5:]))
                # rolling_score_max_5d: max ultra_score over past 5 bars (excludes current)
                _rolling_score_max = max(_ultra_score_history[-5:]) if _ultra_score_history else 0.0
                _beta_row["turbo_score"] = turbo_score_val
                _beta_result = _calc_beta_score(_beta_row, _beta_hist, universe,
                                                rolling_score_max=_rolling_score_max)
                _beta_history.append({"T": _beta_row["T"], "Z": _beta_row["Z"]})
                if len(_beta_history) > 10:
                    _beta_history.pop(0)
            except Exception:
                pass

        # GOG / SETUP / CONTEXT per bar
        _gog_tier_val  = str(gog_tier_ser.iloc[i]    or "")
        _gog_score_val = float(gog_score_ser.iloc[i]) if not pd.isna(gog_score_ser.iloc[i]) else 0.0
        _setup_str     = str(gog_setup_ser.iloc[i]   or "")
        _ctx_str       = str(gog_context_ser.iloc[i] or "")
        setup_list   = [t for t in _setup_str.split()  if t]
        context_list = [t for t in _ctx_str.split()    if t]

        # Pine 260520/260521: body/wick, gap/range, line5
        _bar_body_wick = ""
        _bar_gap_range = ""
        _bar_line5 = _line5_arr[i] if _line5_arr is not None else ""
        if _bar_shape_fn is not None and i > 0:
            _prev_row = df.iloc[i - 1]
            try:
                _atr_val = float(_atr_arr.iloc[i]) if _atr_arr is not None else 0.0
                if pd.isna(_atr_val):
                    _atr_val = 0.0
                _shape = _bar_shape_fn(
                    o=float(row["open"]), h=float(row["high"]),
                    l=float(row["low"]),  c=float(row["close"]),
                    prev_o=float(_prev_row["open"]), prev_h=float(_prev_row["high"]),
                    prev_l=float(_prev_row["low"]),  prev_c=float(_prev_row["close"]),
                    atr=_atr_val,
                )
                _bar_body_wick = _shape["bar_body_wick"]
                _bar_gap_range = _shape["bar_gap_range"]
            except Exception:
                pass

        # ── 260523 per-bar chip list ───────────────────────────────────────
        wy523_list: list = []
        if _ad_cluster_arr[i]:    wy523_list.append("AD-CLU")
        elif _ad_fresh_arr[i]:    wy523_list.append("AD-FR")
        if _wyc_spring_arr[i]:    wy523_list.append("SPRING")
        if _wyc_sos_arr[i]:       wy523_list.append("SOS")
        _wp = _wyc_phase_arr[i]
        if _wp and _wp not in ("", "NEUTRAL"):
            wy523_list.append(_wp)        # MARKUP / MKDN / ACC_TR / DIST_TR / UTAD
        if _wyc_in_tr_arr[i]:     wy523_list.append("InTR")
        if _wyc_sow_arr[i]:       wy523_list.append("SOW")
        if _prebreak_prime_arr[i]:      wy523_list.append("PRIME★")
        elif _prebreak_ready_arr[i]:    wy523_list.append("READY")
        elif _prebreak_watch_arr[i]:    wy523_list.append("WATCH")
        if _pb_lvbo_arr[i]:        wy523_list.append("LVBO")
        if _pb_wvf_confirm_arr[i]: wy523_list.append("WVF")
        if _pb_stop_cause_arr[i]:  wy523_list.append("W-PH")
        if _pb_macro_pen_arr[i]:   wy523_list.append("PEN")
        if _pb_pp_rtv_arr[i]:      wy523_list.append("PP+RTV")
        if _pb_fly_cd_c_arr[i]:    wy523_list.append("FLY-C")
        if _pb_follow_arr[i]:      wy523_list.append("FOLLOW")
        # swing chip on the bar it becomes KNOWN — pivot + 3 (user 2026-11-01: "im barze sadac signali realurad movidoda").
        # Strict logic kept (user 2026-10-28): a pivot at exactly the previous pivot's price shows as EQL / EQH. A lower low
        # above the low that launched the last higher high reads LL·sHL (internal LL, structural HL); mirror HH·sLH.
        # Display only: swing_type in the data / CSV / filters / research stays on the pivot bar (app convention).
        _swc = []
        for _r in (_swing_conf_arr[i] or []):
            wy523_list.append(_r["chip"])
            _swc.append({"chip": _r["chip"], "n": _r.get("n"), "piv_date": _bar_dates[_r["piv"]], "price": round(_r["price"], 4),
                         "ref_date": _bar_dates[_r["ref"][0]] if _r["ref"] else None,
                         "ref_price": round(_r["ref"][1], 4) if _r["ref"] else None})

        # 260529 Wyckoff V2 (w2) + structure triggers (wt) — WYCK row
        wyck_list: list = []
        if _w2_sc[i]:   wyck_list.append("SC")
        if _w2_ar[i]:   wyck_list.append("AR")
        if _w2_st[i]:   wyck_list.append("ST")
        if _w2_spr[i]:  wyck_list.append("SPR")
        if _w2_sos2[i]: wyck_list.append("SOS")
        if _w2_jac[i]:  wyck_list.append("JAC")
        if _w2_lps[i]:  wyck_list.append("LPS")
        if _w2_evr[i]:  wyck_list.append("EVR")
        if _wt_spr[i]:  wyck_list.append("tSPR")
        if _wt_sos[i]:  wyck_list.append("tSOS")
        if _wt_lps[i]:  wyck_list.append("tLPS")
        if _wt_evr[i]:  wyck_list.append("tEVR")

        # Chart-format L code (single value matching chart tooltip exactly).
        # Logic mirrors signal_logic.compute_tz_wlnbb_for_bar(): ascending concat
        # of active L1..L6 digit flags. E.g. L4 AND L6 → "L46" (not "L64").
        # Falls back to priority-named labels (BO_UP, FRI34, etc.) when no L digit
        # is active but a non-L wlnbb signal fires.
        try:
            if i < len(wlnbb):
                _wlnbb_row = wlnbb.iloc[i]
                _digits = "".join(
                    str(d) for d in range(1, 7)
                    if bool(_wlnbb_row.get(f"L{d}", False))
                )
                if _digits:
                    _l_chart = "L" + _digits
                else:
                    # No L digit active → fall back to priority-named wlnbb signals
                    _l_chart = ""
                    for _name in ("FRI34", "FRI43", "FRI64", "BLUE", "CCI_READY",
                                  "CCI_0_RETEST_OK", "CCI_BLUE_TURN",
                                  "BE_UP", "BE_DN", "BO_UP", "BO_DN",
                                  "BX_UP", "BX_DN", "FUCHSIA_RL", "FUCHSIA_RH",
                                  "PRE_PUMP"):
                        if bool(_wlnbb_row.get(_name, False)):
                            _l_chart = _name
                            break
            else:
                _l_chart = ""
        except Exception:
            _l_chart = ""

        result.append({
            "date":       date_val,
            "open":       float(row["open"]),
            "high":       float(row["high"]),
            "low":        float(row["low"]),
            "close":      float(row["close"]),
            "volume":     float(row["volume"]),
            "vol_bucket": vol_bkt,
            "bar_body_wick": _bar_body_wick,
            "bar_gap_range": _bar_gap_range,
            "bar_line5":     _bar_line5,
            "tz":        tz,
            "l":         l_list,
            "l_chart":   _l_chart,           # ← new: single chart-format L code (e.g. "L1", "L34")
            "f":         f_list,
            "fly":       fly_list,
            "g":         g_list,
            "b":         b_list,
            "combo":     combo_list,
            "vol":       vol_list,
            "vabs":      vabs_list,
            "wick":      wick_list,
            "ultra":          ultra_list,
            "setup":          setup_list,
            "gog_tier":       _gog_tier_val,
            "context":        context_list,
            "wy523":          wy523_list,
            "wyck":           wyck_list,   # 260529 Wyckoff V2 (SC/AR/ST/SPR/SOS/JAC/LPS/EVR + tSPR/tSOS/tLPS/tEVR)
            # ── 260523 individual fields (sync: ULTRA screener = Superchart = CSV) ──
            "ad_fresh":         bool(_ad_fresh_arr[i]),
            "ad_cluster":       bool(_ad_cluster_arr[i]),
            "wyc_phase":        str(_wyc_phase_arr[i] or ""),
            "wyc_spring":       bool(_wyc_spring_arr[i]),
            "wyc_sos":          bool(_wyc_sos_arr[i]),
            "wyc_in_tr":        bool(_wyc_in_tr_arr[i]),
            "wyc_sow":          bool(_wyc_sow_arr[i]),
            "prebreak_score":   float(_wy523_df["prebreak_score"].iloc[i]) if (_wy523_df is not None and "prebreak_score" in _wy523_df.columns) else 0.0,
            "prebreak_prime":   bool(_prebreak_prime_arr[i]),
            "prebreak_ready":   bool(_prebreak_ready_arr[i]),
            "prebreak_watch":   bool(_prebreak_watch_arr[i]),
            "pb_lvbo":          bool(_pb_lvbo_arr[i]),
            "pb_wvf_confirm":   bool(_pb_wvf_confirm_arr[i]),
            "pb_stop_cause":    bool(_pb_stop_cause_arr[i]),
            "pb_macro_penalty": bool(_pb_macro_pen_arr[i]),
            "swing_type":       str(_swing_type_arr[i] or ""),
            "swing_conf":       _swc,
            "hl_run":           _hl_run_arr[i],
            "lh_run":           _lh_run_arr[i],
            "gog_score":      _gog_score_val,
            "gog1": 1 if _gog_tier_val.startswith("G1") else 0,
            "gog2": 1 if _gog_tier_val.startswith("G2") else 0,
            "gog3": 1 if _gog_tier_val.startswith("G3") else 0,
            "signal_score": _gog_score_val,
            "turbo_score":           turbo_score_val,
            # ── Canonical score columns — uppercase (stock_stat CSV / replay engine) ──
            "FINAL_BULL_SCORE":      canonical["FINAL_BULL_SCORE"],
            "ROCKET_SCORE":          canonical["ROCKET_SCORE"],
            "CLEAN_ENTRY_SCORE":     canonical["CLEAN_ENTRY_SCORE"],
            "SHAKEOUT_ABSORB_SCORE": canonical["SHAKEOUT_ABSORB_SCORE"],
            "EXTRA_BULL_SCORE":      canonical["EXTRA_BULL_SCORE"],
            "EXPERIMENTAL_SCORE":    canonical["EXPERIMENTAL_SCORE"],
            "REBOUND_SQUEEZE_SCORE": canonical["REBOUND_SQUEEZE_SCORE"],
            "HARD_BEAR_SCORE":       canonical["HARD_BEAR_SCORE"],
            "VOLATILITY_RISK_SCORE": canonical["VOLATILITY_RISK_SCORE"],
            "HAS_ELITE_MODEL":       canonical["HAS_ELITE_MODEL"],
            "HAS_REBOUND_MODEL":     canonical["HAS_REBOUND_MODEL"],
            "HAS_STRONG_BULL_MODEL": canonical["HAS_STRONG_BULL_MODEL"],
            "FINAL_REGIME":          canonical["FINAL_REGIME"],
            "FINAL_SCORE_BUCKET":    canonical["FINAL_SCORE_BUCKET"],
            # ── Lowercase aliases — required by SuperchartPanel.jsx CSV export ──
            # JavaScript key access is case-sensitive; b.final_bull_score !== b.FINAL_BULL_SCORE
            "final_bull_score":      canonical["FINAL_BULL_SCORE"],
            "rocket_score":          canonical["ROCKET_SCORE"],
            "clean_entry_score":     canonical["CLEAN_ENTRY_SCORE"],
            "shakeout_absorb_score": canonical["SHAKEOUT_ABSORB_SCORE"],
            "extra_bull_score":      canonical["EXTRA_BULL_SCORE"],
            "experimental_score":    canonical["EXPERIMENTAL_SCORE"],
            "rebound_squeeze_score": canonical["REBOUND_SQUEEZE_SCORE"],
            "hard_bear_score":       canonical["HARD_BEAR_SCORE"],
            "volatility_risk_score": canonical["VOLATILITY_RISK_SCORE"],
            "has_elite_model":       canonical["HAS_ELITE_MODEL"],
            "has_rebound_model":     canonical["HAS_REBOUND_MODEL"],
            "has_strong_bull_model": canonical["HAS_STRONG_BULL_MODEL"],
            "final_regime":          canonical["FINAL_REGIME"],
            "final_score_bucket":    canonical["FINAL_SCORE_BUCKET"],
            "rtb_phase":      rtb_phase_val,
            "rtb_total":      rtb_total_val,
            "rtb_transition": rtb_transition_val,
            "rtb_build":      rtb_build_val,
            "rtb_turn":       rtb_turn_val,
            "rtb_ready":      rtb_ready_val,
            "rtb_late":       rtb_late_val,
            "rtb_bonus3":     rtb_bonus3_val,
            "dbg_context_ready":        dbg_context_ready_val,
            "dbg_t4_ctx":               dbg_t4_ctx_val,
            "dbg_t6_ctx":               dbg_t6_ctx_val,
            "dbg_t4t6_activation_plus": dbg_t4t6_activation_plus_val,
            "dbg_launch_cluster_count": dbg_launch_cluster_count_val,
            "dbg_pending_phase":        dbg_pending_phase_val,
            "dbg_pending_phase_count":  dbg_pending_phase_count_val,
            # ── RSI / CCI (numeric values for SuperChart display) ──────────────
            "rsi":              rsi_val,
            "cci":              cci_val,
            # ── Profile playbook per-bar (all fields from unified function) ────
            "profile_playbook_version":  _pf_result.get("profile_playbook_version", ""),
            "profile_name":              _pf_result.get("profile_name", ""),
            "profile_score":             _pf_result.get("profile_score", 0),
            "profile_category":          _pf_result.get("profile_category", "WATCH"),
            "sweet_spot_active":         int(_pf_result.get("sweet_spot_active", False)),
            "late_warning":              int(_pf_result.get("late_warning", False)),
            "bear_context_last_3":       _pf_result.get("bear_context_last_3", 0),
            "bear_context_last_5":       _pf_result.get("bear_context_last_5", 0),
            "bull_confirm_now":          _pf_result.get("bull_confirm_now", 0),
            "bear_to_bull_confirmed":    _pf_result.get("bear_to_bull_confirmed", 0),
            "bear_to_bull_bars_ago":     _pf_result.get("bear_to_bull_bars_ago", 0),
            "bear_to_bull_bonus":        _pf_result.get("bear_to_bull_bonus", 0),
            "bear_to_bull_pairs":        _pf_result.get("bear_to_bull_pairs", []),
            "base_profile_score_without_btb": _pf_result.get("base_profile_score_without_btb", 0),
            "category_without_btb":      _pf_result.get("category_without_btb", "WATCH"),
            "category_with_btb":         _pf_result.get("category_with_btb", "WATCH"),
            "btb_category_upgrade":      _pf_result.get("btb_category_upgrade", 0),
            "btb_created_sweet_spot":    _pf_result.get("btb_created_sweet_spot", 0),
            "btb_late_clamped":          _pf_result.get("btb_late_clamped", 0),
            "btb_sweet_spot_allowed_profile": _pf_result.get("btb_sweet_spot_allowed_profile", 0),
            "active_signals":            _pf_result.get("active_signals", []),
            # ── BETA Score ────────────────────────────────────────────────────
            "beta_score":    _beta_result["beta_score"],
            "beta_raw":      _beta_result["beta_raw"],
            "beta_setup":    _beta_result["beta_setup"],
            "beta_momentum": _beta_result["beta_momentum"],
            "beta_excess":   _beta_result["beta_excess"],
            "beta_zone":     _beta_result["beta_zone"],
            "beta_auto_buy": _beta_result["beta_auto_buy"],
            # rolling_score_max_5d — populated below after ultra_score is computed
            "rolling_score_max_5d": (
                max(_ultra_score_history[-5:]) if _ultra_score_history else 0.0
            ),
            # ── ALL_SIGNALS text ────────────────────────────────────────────────
            "all_signals": str(gog_all_sig_ser.iloc[i] or "") if i < len(gog_all_sig_ser) else "",
            # ── GOG sub-tier booleans ───────────────────────────────────────────
            "g1p": 1 if _gog_tier_val.startswith("G1P") else 0,
            "g2p": 1 if _gog_tier_val.startswith("G2P") else 0,
            "g3p": 1 if _gog_tier_val.startswith("G3P") else 0,
            "g1l": 1 if _gog_tier_val.startswith("G1L") else 0,
            "g2l": 1 if _gog_tier_val.startswith("G2L") else 0,
            "g3l": 1 if _gog_tier_val.startswith("G3L") else 0,
            "g1c": 1 if _gog_tier_val.startswith("G1C") else 0,
            "g2c": 1 if _gog_tier_val.startswith("G2C") else 0,
            "g3c": 1 if _gog_tier_val.startswith("G3C") else 0,
            # ── VABS individual booleans ────────────────────────────────────────
            "sig_best":    int(_b(vabs, "best_sig")),
            "sig_strong":  int(_b(vabs, "strong_sig")),
            "sig_vbo_dn":  int(_b(vabs, "vbo_dn")),
            "sig_ns_vabs": int(_b(vabs, "ns")),
            "sig_nd_vabs": int(_b(vabs, "nd")),
            "sig_sc":      int(_b(vabs, "sc")),
            "sig_bc":      int(not vabs.empty and "bc" in vabs.columns and i < len(vabs) and int(vabs.iloc[i].get("bc", 0) or 0) > 0),
            "sig_abs":     int(_b(vabs, "abs_sig")),
            "sig_clm":     int(_b(vabs, "climb_sig")),
            # ── UltraV2 individual booleans ────────────────────────────────────
            "sig_best_up": int(_b(ultraV2, "best_long")),
            "sig_fbo_up":  int(_b(ultraV2, "fbo_bull")),
            "sig_eb_up":   int(_b(ultraV2, "eb_bull")),
            "sig_3up":     int(_b(ultraV2, "ultra_3up")),
            "sig_fbo_dn":  int(_b(ultraV2, "fbo_bear")),
            "sig_eb_dn":   int(_b(ultraV2, "eb_bear")),
            "sig_4bf_dn":  int(_b(ultraV2, "bf_sell")),
            # ── wlnbb L-signal booleans ────────────────────────────────────────
            "sig_fri34": int(_b(wlnbb, "FRI34")),
            "sig_fri43": int(_b(wlnbb, "FRI43")),
            "sig_fri64": int(_b(wlnbb, "FRI64")),
            "sig_l555":  int(_b(wlnbb, "L555")),
            "sig_l2l4":  int(_b(wlnbb, "ONLY_L2L4")),
            "sig_blue":  int(_b(wlnbb, "BLUE")),
            "sig_cci":   int(_b(wlnbb, "CCI_READY")),
            "sig_cci0r": int(_b(wlnbb, "CCI_0_RETEST_OK")),
            "sig_ccib":  int(_b(wlnbb, "CCI_BLUE_TURN")),
            "sig_bo_dn": int(_b(wlnbb, "BO_DN")),
            "sig_bx_dn": int(_b(wlnbb, "BX_DN")),
            "sig_be_dn": int(_b(wlnbb, "BE_DN")),
            "sig_rl":    int(_b(wlnbb, "FUCHSIA_RL")),
            "sig_rh":    int(_b(wlnbb, "FUCHSIA_RH")),
            "sig_pp":    int(_b(wlnbb, "PRE_PUMP")),
            # ── G individual booleans ──────────────────────────────────────────
            "sig_g1":  int(_b(g_sigs, "g1")),
            "sig_g2":  int(_b(g_sigs, "g2")),
            "sig_g4":  int(_b(g_sigs, "g4")),
            "sig_g6":  int(_b(g_sigs, "g6")),
            "sig_g11": int(_b(g_sigs, "g11")),
            # ── B individual booleans ──────────────────────────────────────────
            "sig_b1":  int(_b(b_sigs, "b1")),
            "sig_b2":  int(_b(b_sigs, "b2")),
            "sig_b3":  int(_b(b_sigs, "b3")),
            "sig_b4":  int(_b(b_sigs, "b4")),
            "sig_b5":  int(_b(b_sigs, "b5")),
            "sig_b6":  int(_b(b_sigs, "b6")),
            "sig_b7":  int(_b(b_sigs, "b7")),
            "sig_b8":  int(_b(b_sigs, "b8")),
            "sig_b9":  int(_b(b_sigs, "b9")),
            "sig_b10": int(_b(b_sigs, "b10")),
            "sig_b11": int(_b(b_sigs, "b11")),
            # ── F individual booleans ──────────────────────────────────────────
            "sig_f1":  int(_b(f_sigs, "f1")),
            "sig_f2":  int(_b(f_sigs, "f2")),
            "sig_f3":  int(_b(f_sigs, "f3")),
            "sig_f4":  int(_b(f_sigs, "f4")),
            "sig_f5":  int(_b(f_sigs, "f5")),
            "sig_f6":  int(_b(f_sigs, "f6")),
            "sig_f7":  int(_b(f_sigs, "f7")),
            "sig_f8":  int(_b(f_sigs, "f8")),
            "sig_f9":  int(_b(f_sigs, "f9")),
            "sig_f10": int(_b(f_sigs, "f10")),
            "sig_f11": int(_b(f_sigs, "f11")),
            # ── FLY booleans ───────────────────────────────────────────────────
            "sig_fly_abcd": int(_b(fly_sigs, "fly_abcd")),
            "sig_fly_cd":   int(_b(fly_sigs, "fly_cd")),
            "sig_fly_bd":   int(_b(fly_sigs, "fly_bd")),
            "sig_fly_ad":   int(_b(fly_sigs, "fly_ad")),
            # ── Wick booleans ──────────────────────────────────────────────────
            "sig_wk_up": int(_b(wick, "WICK_BULL_CONFIRM")),
            "sig_wk_dn": int(_b(wick, "WICK_BEAR_CONFIRM")),
            "sig_x1":    int(_b(wick, "x1_wick")),
            "sig_x2":    int(_b(wick, "x2_wick")),
            "sig_x1g":   int(_b(wick, "x1g_wick")),
            "sig_x3":    int(_b(wick, "x3_wick")),
            # ── Combo booleans ─────────────────────────────────────────────────
            "sig_bias_up": int(_b(combo_df, "bias_up")),
            "sig_bias_dn": int(_b(combo_df, "bias_down")),
            "sig_svs":     int(_b(combo_df, "svs_2809")),
            "sig_conso":   int(_b(combo_df, "conso_2809")),
            "sig_p2":      int(_b(combo_df, "preup2")),
            "sig_p3":      int(_b(combo_df, "preup3")),
            "sig_p50":     int(_b(combo_df, "preup50")),
            "sig_p89":     int(_b(combo_df, "preup89")),
            "sig_buy":     int(_b(combo_df, "buy_2809")),
            "sig_3g":      int(_b(combo_df, "sig3g")),
            # ── Volume ATR / spike ─────────────────────────────────────────────
            "sig_va":      int(bool(va_ser.iloc[i])),
            "sig_vol_5x":  int(float(vol_ratio.iloc[i]) >= 5),
            "sig_vol_10x": int(float(vol_ratio.iloc[i]) >= 10),
            "sig_vol_20x": int(float(vol_ratio.iloc[i]) >= 20),
            # ── TZ state booleans ──────────────────────────────────────────────
            "sig_tz":       int(int(tz_state_ser.iloc[i]) >= 1),
            "sig_t":        int(bool(tz_s.startswith("T"))),
            "sig_z":        int(bool(tz_s.startswith("Z"))),
            "sig_tz3":      int(int(tz_state_ser.iloc[i]) == 3),
            "sig_tz2":      int(int(tz_state_ser.iloc[i]) == 2),
            "sig_tz_flip":  int(sig_row["tz_bull_flip"]),
            "sig_cd":       int(sig_row["cd"]),
            "sig_ca":       int(sig_row["ca"]),
            "sig_cw":       int(sig_row["cw"]),
            "sig_seq_bcont":int(bool(seq_bcont_ser.iloc[i])),
            # ── P66/P55 (PREUP EMA cross-up) ──────────────────────────────────
            "sig_p66": int(bool(_p66_ser.iloc[i])),
            "sig_p55": int(bool(_p55_ser.iloc[i])),
            # ── D-family (PREDN EMA cross-down) ───────────────────────────────
            "sig_d66": int(bool(_d66_ser.iloc[i])),
            "u_sig":   str(_u_arr[i]),
            "dn_sig":  str(_dn_arr[i]),
            "u_n":     int(_un_arr[i]),
            "dn_n":    int(_dnn_arr[i]),
            "ub_early": int(_ube_arr[i]),
            "sig_d55": int(bool(_d55_ser.iloc[i])),
            "sig_d89": int(bool(_d89_ser.iloc[i])),
            "sig_d50": int(bool(_d50_ser.iloc[i])),
            "sig_d3":  int(bool(_d3_ser.iloc[i])),
            "sig_d2":  int(bool(_d2_ser.iloc[i])),
            # ── CISD ──────────────────────────────────────────────────────────
            "sig_cisd_cplus":       int(_b(_cisd_df, "PLUS_CISD")),
            "sig_cisd_cplus_minus": int(_b(_cisd_df, "CISD_PPM")),
            "sig_cisd_cplus_mm":    int(_b(_cisd_df, "CISD_PMM")),
            "sig_cisd_plus_struct":  int(_b(_cisd_df, "PLUS_STRUCT")),
            "sig_cisd_minus_struct": int(_b(_cisd_df, "MINUS_STRUCT")),
            "sig_cisd_seq":          int(_b(_cisd_df, "CISD_SEQ")),
            "sig_cisd_mpm":          int(_b(_cisd_df, "CISD_MPM")),
            # ── PARA context ──────────────────────────────────────────────────
            "sig_para_prep":   int(bool(_para_df.iloc[i]["para_prep"])   if _para_df is not None and i < len(_para_df) and "para_prep"   in _para_df.columns else 0),
            "sig_para_start":  int(bool(_para_df.iloc[i]["para_start"])  if _para_df is not None and i < len(_para_df) and "para_start"  in _para_df.columns else 0),
            "sig_para_plus":   int(bool(_para_df.iloc[i]["para_plus"])   if _para_df is not None and i < len(_para_df) and "para_plus"   in _para_df.columns else 0),
            "sig_para_retest": int(bool(_para_df.iloc[i]["para_retest"]) if _para_df is not None and i < len(_para_df) and "para_retest" in _para_df.columns else 0),
            # ── Delta extras ──────────────────────────────────────────────────
            "sig_flp_up":      int(_b(_delta_df, "flip_bull")),
            "sig_org_up":      int(_b(_delta_df, "orange_bull")),
            "sig_dd_up_red":   int(_b(_delta_df, "blast_bull_red")),
            "sig_d_up_red":    int(_b(_delta_df, "surge_bull_red")),
            "sig_d_dn_green":  int(_b(_delta_df, "surge_bear_grn")),
            "sig_dd_dn_green": int(_b(_delta_df, "blast_bear_grn")),
            # ── Delta extras, part 2 (2026-09-24) — compute_delta() (delta_engine.py) computes
            # 23 columns; only the 6 above were ever read out. The other 17 — including
            # absorb_bull, which is the "ABSORB" +15 bonus in ultra_score_v3's earn component
            # and V4's d_absorb_bull(5) — were silently always 0/missing on every Superchart bar.
            # Found chasing a UV3 mismatch on GIS (user: "ratoma sxvaoba RSI shi" — RSI itself
            # turned out fine, this was the real gap). UI names are a straight "d_" + delta_
            # engine's own column name (confirmed passthrough in ultra_db_scan.py's
            # _PASSTHROUGH_SIGNAL_COLS), so no alias table needed — just extract them.
            "d_strong_bull":  int(_b(_delta_df, "strong_bull")),
            "d_strong_bear":  int(_b(_delta_df, "strong_bear")),
            "d_absorb_bull":  int(_b(_delta_df, "absorb_bull")),
            "d_absorb_bear":  int(_b(_delta_df, "absorb_bear")),
            "d_div_bull":     int(_b(_delta_df, "div_bull")),
            "d_div_bear":     int(_b(_delta_df, "div_bear")),
            "d_cd_bull":      int(_b(_delta_df, "cd_bull")),
            "d_cd_bear":      int(_b(_delta_df, "cd_bear")),
            "d_surge_bull":   int(_b(_delta_df, "surge_bull")),
            "d_surge_bear":   int(_b(_delta_df, "surge_bear")),
            "d_blast_bull":   int(_b(_delta_df, "blast_bull")),
            "d_blast_bear":   int(_b(_delta_df, "blast_bear")),
            "d_spring":       int(_b(_delta_df, "spring")),
            "d_upthrust":     int(_b(_delta_df, "upthrust")),
            "d_flip_bear":    int(_b(_delta_df, "flip_bear")),
            # ── NS/ND Delta (combo vs vabs disambiguation) ────────────────────
            "sig_ns_delta": int("NS" in combo_list and "NS" not in vabs_list),
            "sig_nd_delta": int("ND" in combo_list and "ND" not in vabs_list),
            # ── Meta family any-flags (derived) ───────────────────────────────
            "sig_any_f":    int(any(_b(f_sigs,  f"f{n}") for n in range(1, 12))),
            "sig_any_b":    int(any(_b(b_sigs,  f"b{n}") for n in range(1, 12))),
            "sig_any_p":    int(_b(combo_df,"preup2") or _b(combo_df,"preup3") or
                                _b(combo_df,"preup50") or _b(combo_df,"preup89") or
                                bool(_p66_ser.iloc[i]) or bool(_p55_ser.iloc[i])),
            "sig_any_d":    int(bool(_d66_ser.iloc[i]) or bool(_d55_ser.iloc[i]) or
                                bool(_d89_ser.iloc[i]) or bool(_d50_ser.iloc[i]) or
                                bool(_d3_ser.iloc[i])  or bool(_d2_ser.iloc[i])),
            "sig_l_any":    int(_b(wlnbb,"L34") or _b(wlnbb,"L43") or
                                _b(wlnbb,"L64") or _b(wlnbb,"L22") or _b(wlnbb,"L555")),
            "sig_be_any":   int(_b(wlnbb,"BE_UP") or _b(wlnbb,"BE_DN") or
                                _b(ultraV2,"eb_bull") or _b(ultraV2,"eb_bear")),
            "sig_gog_plus": int(_gog_tier_val.startswith("G1P") or
                                _gog_tier_val.startswith("G2P") or
                                _gog_tier_val.startswith("G3P")),
            "sig_not_ext":  int(not (_b(sig_df,"already_extended")
                                     if not sig_df.empty and "already_extended" in sig_df.columns
                                     else False)),
            # ── RSI thresholds ─────────────────────────────────────────────────
            "sig_rsi_le_35": int(rsi_val is not None and rsi_val <= 35),
            "sig_rsi_ge_70": int(rsi_val is not None and rsi_val >= 70),
            # ── Price vs EMA ───────────────────────────────────────────────────
            "sig_price_gt_20":  int(float(row["close"]) > float(_ema20.iloc[i])),
            "sig_price_gt_50":  int(float(row["close"]) > float(_ema50.iloc[i])),
            "sig_price_gt_89":  int(float(row["close"]) > float(_ema89.iloc[i])),
            "sig_price_gt_200": int(float(row["close"]) > float(_ema200.iloc[i])),
            "sig_price_lt_20":  int(float(row["close"]) < float(_ema20.iloc[i])),
            "sig_price_lt_50":  int(float(row["close"]) < float(_ema50.iloc[i])),
            "sig_price_lt_89":  int(float(row["close"]) < float(_ema89.iloc[i])),
            "sig_price_lt_200": int(float(row["close"]) < float(_ema200.iloc[i])),
            # ── Raw individual signal booleans ─────────────────────────────────
            "raw_load":      int(_b(vabs, "load_sig")),
            "raw_sq":        int(_b(vabs, "sq")),
            "raw_vbo_up":    int(_b(vabs, "vbo_up")),
            "raw_bo_up":     int(_b(wlnbb, "BO_UP")),
            "raw_be_up":     int(_b(wlnbb, "BE_UP")),
            "raw_bx_up":     int(_b(wlnbb, "BX_UP")),
            "raw_l34":       int(_b(wlnbb, "L34")),
            "raw_l43":       int(_b(wlnbb, "L43")),
            "raw_l64":       int(_b(wlnbb, "L64")),
            "raw_l22":       int(_b(wlnbb, "L22")),
            "raw_f8":        int(_b(f_sigs, "f8")),
            "raw_f3":        int(_b(f_sigs, "f3")),
            "raw_f4":        int(_b(f_sigs, "f4")),
            "raw_f6":        int(_b(f_sigs, "f6")),
            "raw_f11":       int(_b(f_sigs, "f11")),
            "raw_t10":       int(tz_s == "T10"),
            "raw_t11":       int(tz_s == "T11"),
            "raw_t12":       int(tz_s == "T12"),
            "raw_z10":       int(tz_s == "Z10"),
            "raw_z11":       int(tz_s == "Z11"),
            "raw_z12":       int(tz_s == "Z12"),
            "raw_z4":        int(tz_s == "Z4"),
            "raw_z6":        int(tz_s == "Z6"),
            "raw_z9":        int(tz_s == "Z9"),
            "raw_sig260308": int(_b(ultra260, "sig_260308")),
            "raw_l88":       int(_b(ultra260, "sig_l88")),
            "raw_um":        int(_b(combo_df, "um_2809")),
            "raw_svs_raw":   int(_b(combo_df, "svs_2809")),
            "raw_cons":      int(_b(combo_df, "cons_atr") if not combo_df.empty and "cons_atr" in combo_df.columns else False),
            "raw_buy_here":  int(_b(combo_df, "buy_2809")),
            "raw_atr_brk":   int(_b(combo_df, "atr_brk")),
            "raw_bb_brk":    int(_b(combo_df, "bb_brk")),
            "raw_hilo_buy":  int(_b(combo_df, "hilo_buy")),
            "raw_rtv":       int(_b(combo_df, "rtv")),
            "raw_three_g":   int(_b(combo_df, "sig3g")),
            "raw_rocket":    int(_b(combo_df, "rocket")),
            "raw_bf4":       int(_b(ultraV2, "bf_buy")),
            "raw_w":         int(_b(wick, "WICK_BULL_CONFIRM")),
            # ── Diagnostics ────────────────────────────────────────────────────
            "already_extended": int(_b(sig_df, "already_extended") if not sig_df.empty and "already_extended" in sig_df.columns else False),
        })

        # Canonical combo / VABS / WLNBB / Wyckoff booleans (2026-09-24). `sig_row` above already
        # holds every one of these under the exact SIG_GROUPS key (vbo_up, hilo_buy, bx_up, …) —
        # it was built for the turbo score and then discarded, while the output dict only carried
        # raw_* / sig_* spellings. Ultra's DB path promotes raw_atr_brk → atr_brk etc. at import
        # (incremental_delta.py) and stores these as passthrough columns, so on Ultra they fire and
        # here they never did: ICE 160 vs 100 traced to exactly VBO↑/HILO↑/BX↑/BE↑ (+20) and tLPS
        # (+5) among others. setdefault — never overwrite a key the dict already carries.
        _b_last = result[-1]
        for _k in ("vbo_up", "bo_up", "bx_up", "be_up", "rocket", "rtv", "hilo_buy",
                   "bb_brk", "um_2809", "bf_buy", "sq", "load_sig", "abs_sig", "climb_sig", "ns",
                   "sc", "svs_2809", "conso_2809", "fbo_bull", "eb_bull", "ultra_3up", "buy_2809",
                   "sig3g", "va", "cd", "ca", "cw", "seq_bcont"):
            _b_last.setdefault(_k, int(bool(sig_row.get(_k))))
        for _k, _arr in (("w2_sc", _w2_sc), ("w2_ar", _w2_ar), ("w2_st", _w2_st),
                         ("w2_spring", _w2_spr), ("w2_sos", _w2_sos2), ("w2_jac", _w2_jac),
                         ("w2_lps", _w2_lps), ("w2_evr", _w2_evr),
                         ("w2_accum", _w2_acc), ("w2_break", _w2_brk),
                         ("wt_spring", _wt_spr), ("wt_sos", _wt_sos), ("wt_lps", _wt_lps),
                         ("wt_evr", _wt_evr)):
            _b_last.setdefault(_k, int(bool(_arr[i])) if i < len(_arr) else 0)

        # Track ultra_score for next bar's DECAY MEMORY BONUS (rolling_score_max_5d).
        # Also expose ultra_score / ultra_score_band on the per-bar dict so
        # downstream consumers (ULTRA Pump Research, stock_stat, replays) can
        # read the historical ULTRA scoring directly without recomputing.
        try:
            _us = _compute_ultra_score(result[-1])
            _us_val = float(_us.get("ultra_score", 0) or 0)
            result[-1]["ultra_score"]      = _us_val
            result[-1]["ultra_score_band"] = _us.get("ultra_score_band", "")
            _ultra_score_history.append(_us_val)
            if len(_ultra_score_history) > 10:
                _ultra_score_history.pop(0)
            # ULTRA Score v3 (2026-07-18) per-bar for the SuperChart UV3 row. CORE only
            # (oversold + price-zone + earners) — causal from this bar's rsi/close/signals.
            # The 🏆RS/🎯cluster/🎋TLS bonuses are a LIVE snapshot (not knowable per historical
            # bar), so they are omitted here; the live Ultra screener adds them.
            try:
                from ultra_score import compute_ultra_score_v3 as _cv3
                _v3 = _cv3(result[-1])
                result[-1]["ultra_score_v3"]      = _v3.get("ultra_score_v3", 0)
                result[-1]["ultra_score_v3_band"] = _v3.get("ultra_score_v3_band", "")
                result[-1]["ultra_score_v3_core"] = _v3.get("ultra_score_v3_core", 0)   # == v3 here (no axes per bar)
            except Exception:
                result[-1].setdefault("ultra_score_v3", 0)
                result[-1].setdefault("ultra_score_v3_band", "")
                result[-1].setdefault("ultra_score_v3_core", 0)
        except Exception:
            result[-1].setdefault("ultra_score", 0.0)
            result[-1].setdefault("ultra_score_band", "")
            _ultra_score_history.append(0.0)
            if len(_ultra_score_history) > 10:
                _ultra_score_history.pop(0)

        # prebreak_v3 (additive cluster, 0..50) computed from this bar's signals —
        # so the Superchart V3 row matches the DB/ULTRA prebreak_v3.
        try:
            from prebreak_v3 import calc_prebreak_v3
            result[-1]["prebreak_v3"], result[-1]["prebreak_v3_reasons"] = calc_prebreak_v3(result[-1])
        except Exception:
            result[-1].setdefault("prebreak_v3", 0)
            result[-1].setdefault("prebreak_v3_reasons", "")

    # SACHOKI_BARS_ONLY (2026-12-09): the nightly 1D delta worker only WRITES `bars` (_bar_to_db_row keeps DB columns).
    # The display layers gated by `_disp` below have no `bars` column, read stores / DBs that do not yet hold the new
    # session at 02:30, and were ~3/4 of the worker's time. Skipped there only; Superchart / Ultra / CSV unchanged.
    # Verified DB-row identical with and without them (scratchpad conf_skip_dbrow_test, session 83672b11).
    _disp = not (tf == "1d" and os.environ.get("SACHOKI_BARS_ONLY") == "1")

    # ── ✦ FLY-fresh (validated 2026-07-19, flyfresh.py): the FIRST FLY after a ≥15-bar
    # absence — blind-F1 +0.84%/PF1.13/+4.3σ/5-6yr, TRAIN +0.30 & TEST +1.37 both positive.
    # NOTE the tested-and-rejected refinement: waiting for the SECOND appearance (after the
    # first fizzles) drops the edge to +0.10% — the move runs between F1 and F2. Enter F1.
    try:
        _last_fly = -99
        for _i, _b in enumerate(result):
            _has = bool(_b.get("fly"))
            if _has and (_i - _last_fly) > 15:
                _b["fly_fresh"] = True
            if _has:
                _last_fly = _i
    except Exception:
        pass

    # ── per-bar VSA L-line (l_sig: L1/L3/L5/L12/L25/L46/L34/L64…) ────────────────────────
    # The Superchart L row only carried the WLNBB EVENT chips; the bar's own l_sig — present
    # on EVERY bar and load-bearing for the user's pattern work — was missing (2026-07-19).
    # 1d reads the analytics DB; intraday TFs read their studio DB (matched by epoch).
    try:
        import duckdb as _dk
        if tf == "1d" and not _disp:
            pass
        elif tf == "1d":
            _ac = _dk.connect(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                           "data", "studio_analytics.duckdb"), read_only=True)
            from studio.fill_paths import bars_con as _fbc; _ac = _fbc(_ac, ticker)
            _ldf = _ac.execute(
                "SELECT strftime(CAST(date AS TIMESTAMP),'%Y-%m-%d') d, max(coalesce(l_sig,'')) l, "
                "max(coalesce(z_sig,'')) zs, max(coalesce(t_sig,'')) ts, "
                "max(coalesce(close_suffix,'')) sx, max(coalesce(bar_body_wick,'')) bw, "
                "max(coalesce(bar_gap_range,'')) gr, max(coalesce(bar_line5,'')) q5, "
                "max(coalesce(vol_bucket,'')) vb "
                "FROM bars WHERE ticker = ? GROUP BY 1", [ticker.upper()]).fetchdf()
            _ac.close()
            _lmap = dict(zip(_ldf["d"], _ldf["l"]))
            _ztmap = {d: (z, t) for d, z, t in zip(_ldf["d"], _ldf["zs"], _ldf["ts"])}
            _lyrmap = {r_["d"]: (r_["sx"], r_["bw"], r_["gr"], r_["q5"], r_["vb"])
                       for _, r_ in _ldf.iterrows()}
            for _b in result:
                _v = _lmap.get(str(_b.get("date"))[:10])
                if _v:
                    _b["l_sig"] = _v
                _zt = _ztmap.get(str(_b.get("date"))[:10])
                if _zt:
                    _b["_zt"] = _zt
                _ly = _lyrmap.get(str(_b.get("date"))[:10])
                if _ly:
                    _b["_ly"] = _ly
        else:
            from studio.paths import db_path as _ldbp
            _sc = _dk.connect(_ldbp(f"studio_{tf}.duckdb"), read_only=True)
            _ldf = _sc.execute(
                "SELECT CAST(epoch(CAST(date AS TIMESTAMP)) AS BIGINT) d, max(coalesce(l_sig,'')) l "
                "FROM bars WHERE ticker = ? GROUP BY 1", [ticker.upper()]).fetchdf()
            _sc.close()
            _lmap = dict(zip(_ldf["d"], _ldf["l"]))
            for _b in result:
                _dv = _b.get("date")
                _v = _lmap.get(int(_dv)) if isinstance(_dv, (int, float)) else None
                if _v:
                    _b["l_sig"] = _v
    except Exception:
        log.debug("l_sig attach skipped", exc_info=True)

    # ── L34 GRADE (2026-07-21, l34_grade.py): strength differentiation of L34 bars.
    # Axes that SEPARATE (per-bar path-sim, monotone ladder 0→5: −0.48% → +3.46%):
    #   red (close<open) · near 25-bar low (≤10%) · campaign (prior red-L34 ±5% in 20 bars)
    #   · RSI<40. Volume class does NOT separate; high CLV slightly hurts (dropped).
    # Grade shown only on RED L34 bars: 0-3 extra points over the red base.
    if tf == "1d":
        try:
            _lows = [float(b.get("low") or 0) for b in result]
            _clss = [float(b.get("close") or 0) for b in result]
            _opns = [float(b.get("open") or 0) for b in result]
            _rsis2 = [float(b.get("rsi") or 50) for b in result]
            _isl = [str(b.get("l_sig") or "") == "L34" for b in result]
            for _i, _b in enumerate(result):
                if not _isl[_i] or _clss[_i] >= _opns[_i]:
                    continue
                _g = 0
                _lo25 = min(_lows[max(0, _i - 25):_i] or [0])
                if _lo25 > 0 and _clss[_i] / _lo25 - 1 <= 0.10:
                    _g += 1
                if _rsis2[_i] < 40:
                    _g += 1
                for _k in range(max(0, _i - 20), _i):
                    if _isl[_k] and _clss[_k] < _opns[_k] and _clss[_k] > 0                        and abs(_clss[_i] / _clss[_k] - 1) <= 0.05:
                        _g += 1
                        break
                _b["l34_grade"] = _g
        except Exception:
            log.debug("l34 grade skipped", exc_info=True)

    # ── ✅ EDGE fires per bar (2026-07-20) — the validated Edge-board setups, computed by
    # the SAME edge_replay masks that the backtest uses (backtest == display, no drift).
    # 1d only: the setups are daily-defined. Codes per edge_replay.DISPLAY_SETUPS.
    #
    # SACHOKI_BARS_ONLY (2026-07-29): the nightly delta worker calls this function once per
    # ticker (~9,600 of them) purely to WRITE BARS — it never renders a chart, so none of the
    # decorations below are wanted. But ticker_edges → _prep pulls in FIVE whole-universe
    # aggregates (_load_m15_zdom, _load_intraday_lines over the 33 GB 15m DB, _load_ob_days,
    # _load_h1_dr over the 11 GB 1h DB, _load_rs_ref) and holds them for the life of the
    # process. That is what killed the 1D delta: swap went 2.8 → 22.9 GB in four minutes and
    # the worker was SIGKILLed (rc=137) on every attempt from 2026-07-28 on — the day
    # _load_h1_dr was added — including with the backend fully stopped. It also made each
    # fetch ~4× slower. The worker sets this flag; nothing else does.
    if tf == "1d" and os.environ.get("SACHOKI_BARS_ONLY") != "1":
        try:
            from edge_replay import ticker_edges
            from studio.fill_paths import edges as _fill_edges
            _emap = {**_fill_edges(ticker), **ticker_edges(ticker.upper())}
            for _b in result:
                _e = _emap.get(str(_b.get("date"))[:10])
                if _e:
                    _b["edges"] = _e
        except Exception:
            log.warning("edge attach skipped", exc_info=True)
        # 🗓 ↺W (WEEKLY_CTX_V1 C, 2026-10-24): which of the bar's Edge codes ALREADY fired on the previous complete
        # week's WEEKLY bar (data/weekly_ctx.parquet, nightly) — a late daily fire, −0.67 pp; the Brain sizes it ×0.8.
        try:
            import datetime as _dtx
            import pyarrow.parquet as _pqx
            _wpath = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "weekly_ctx.parquet")
            _wt = _pqx.read_table(_wpath, columns=["k", "w_codes"], filters=[("ticker", "==", ticker.upper())]).to_pandas()
            _wk = {int(k): set(str(c).split()) for k, c in zip(_wt.k, _wt.w_codes) if c}
            for _b in result:
                if not _b.get("edges"):
                    continue
                _d0 = _dtx.date.fromisoformat(str(_b.get("date"))[:10])
                _y, _w, _ = (_d0 - _dtx.timedelta(days=_d0.weekday() + 7)).isocalendar()
                _hit = [c for c in _b["edges"] if c in _wk.get(_y * 100 + _w, ())]
                if _hit:
                    _b["edges_wrep"] = _hit
        except Exception:
            log.debug("weekly-repeat attach skipped", exc_info=True)
        # 🏅 RANK_V1 per bar (2026-09-07): the fire's expected edge (sealed A table) as a percentile of that
        # day's fires across the frame — same warm frame, last 270 sessions; cold frame → row stays empty.
        try:
            from rank_v1 import rank_map as _rkm
            _rm = _rkm()
            if _rm:
                _tku = ticker.upper()
                for _b in result:
                    _rk = _rm.get((_tku, str(_b.get("date"))[:10]))
                    if _rk:
                        _b.update(_rk)
        except Exception:
            log.debug("rank attach skipped", exc_info=True)
        # ⛔ NO-VOLUME-EVENT flag (2026-07-26): the session's biggest 15m bar never reached 2.5× that
        # session's own average. Validated across ALL 29 TZ/L signal codes — a day without a real
        # intraday volume event drops EVERY signal's median by ~4-8pts (Z9 −8.0, T1 −7.1; only Z11
        # resists). Rare (~3% of days) but severe, so it is worth flagging per bar.
        try:
            from edge_replay import _load_intraday_lines
            _dry = _load_intraday_lines()[4]
            _tku = ticker.upper()
            for _b in result:
                _b["no_vol_event"] = (f"{_tku}|{str(_b.get('date'))[:10]}" in _dry)
        except Exception:
            log.debug("vol-event flag skipped", exc_info=True)
        # 💥 the same quantity on EVERY bar (user 2026-10-09): the session's biggest 15m bar ÷ that
        # session's own 15m average. ⛔ above only marks the bottom cell (<2.5×); the Superchart date
        # header now prints the ratio itself, coloured by the validated ladder (<2.5 ⛔ · 2.5-4 mediocre ·
        # ≥4 volume event · ≥6 strong). None = no 15m bars for that day.
        if tf == "1d":
            try:
                import duckdb as _dkv
                from studio.db import tf_db_path as _tfp
                _cv = _dkv.connect(_tfp("15m"), read_only=True)
                # VOL15_SPLIT_V1 (2026-10-09): the biggest 15m bar is the CLOSING bar on 81.5% of days, so
                # max/avg mostly measured the closing auction. Split it: close_x = last bar ÷ middle-bar mean,
                # mid_x = biggest middle bar ÷ middle-bar mean (first & last bars excluded). Measured on
                # 2.4M bars: neither is a clean signal (close_x Q5−Q1 −0.64 but flips by year; mid_x +0.14),
                # so the row shows them as plain context, without a good/bad colour.
                _rows = _cv.execute("""
                    WITH b AS (SELECT CAST(date AS DATE) d, date t, volume v FROM bars WHERE ticker = ? AND volume > 0),
                    g AS (SELECT d, min(t) tf, max(t) tl, count(*) n, sum(v) sv, max(v) mx, avg(v) av,
                                 arg_min(v, t) vf, arg_max(v, t) vl FROM b GROUP BY d HAVING count(*) >= 3),
                    mm AS (SELECT b.d, max(b.v) midmax FROM b JOIN g USING (d) WHERE b.t > g.tf AND b.t < g.tl GROUP BY b.d)
                    SELECT CAST(g.d AS VARCHAR), g.mx / nullif(g.av, 0),
                           g.vl / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0),
                           mm.midmax / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0),
                           g.vf / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0)
                    FROM g LEFT JOIN mm USING (d)""", [ticker.upper()]).fetchall()
                _cv.close()
                _vr = {r[0][:10]: r[1:] for r in _rows}
                _r1 = lambda x: round(float(x), 1) if x is not None else None
                # C relative to the ticker's OWN closing norm (REL_OCM_V1, 2026-10-11): C ÷ median C of the
                # previous 60 15m sessions (min 40, today excluded). Relative C ranked pivots better than
                # absolute C (×1.34 vs ×1.25, 5/5 yrs); O and M stay absolute (relative was equal / worse).
                _crel = {}
                _crel_raw = {}
                _oqr, _mqr = {}, {}
                try:
                    import pandas as _pdv
                    _cs = _pdv.Series({r[0][:10]: r[2] for r in _rows if r[2] is not None}).sort_index().astype(float)
                    _cm = _cs.shift(1).rolling(60, min_periods=40).median()
                    _crel = {d: round(float(v), 2) for d, v in (_cs / _cm).items() if v == v and _cm[d] > 0}
                    _crel_raw = {d: float(v) for d, v in (_cs / _cm).items() if v == v and _cm[d] > 0}  # TURN% buckets need it unrounded
                    # 🩵 relative-blue inputs (user 2026-10-12): this ticker's own REL_Q percentile (vol15_latest.REL_Q, 70th)
                    # of O and of M over the previous 120 15m sessions (min 60, today excluded) — lib/vol15.js compares to them
                    _os = _pdv.Series({r[0][:10]: r[4] for r in _rows if r[4] is not None}).sort_index().astype(float)
                    _ms = _pdv.Series({r[0][:10]: r[3] for r in _rows if r[3] is not None}).sort_index().astype(float)
                    from vol15_latest import REL_Q as _RQ
                    _oq = _os.shift(1).rolling(120, min_periods=60).quantile(_RQ)
                    _mq = _ms.shift(1).rolling(120, min_periods=60).quantile(_RQ)
                    _oqr = {d: round(float(v), 2) for d, v in _oq.items() if v == v}
                    _mqr = {d: round(float(v), 2) for d, v in _mq.items() if v == v}
                except Exception:
                    log.debug("vol15 C-norm skipped", exc_info=True)
                # 💥30m / 💥1H (user 2026-10-11): the same O / C / M built from the SAME 15m bars, grouped into
                # 30- and 60-minute blocks counted from the session's first bar (so the 1H last block is the
                # 15:30-16:00 half hour). 2 decimals — the coarser blocks compress the ratios. C also vs its own
                # 60-session norm. Thresholds live in frontend lib/vol15.js (frequency-matched to 15m).
                _vtf = {}
                try:
                    import pandas as _pdv2
                    import numpy as _npv2
                    _cv2 = _dkv.connect(_tfp("15m"), read_only=True)
                    _q = _cv2.execute("""
                        WITH b AS (SELECT CAST(date AS DATE) d, date t, volume v FROM bars WHERE ticker = ? AND volume > 0),
                        f AS (SELECT d, min(t) t0 FROM b GROUP BY d)
                        SELECT CAST(b.d AS VARCHAR) d, date_diff('minute', f.t0, b.t) mn, b.v
                        FROM b JOIN f USING (d) ORDER BY b.t""", [ticker.upper()]).fetchdf()
                    _cv2.close()
                    for _mins, _tag in ((30, "vol30"), (60, "vol60")):
                        _q["k"] = (_q.mn // _mins).astype(int)
                        _kb = _q.groupby(["d", "k"], sort=True).v.sum().reset_index()
                        _out = {}
                        for _d, _g in _kb.groupby("d", sort=True):
                            _v = _g.v.to_numpy(float)
                            if len(_v) < 3:
                                continue
                            _mid = (_v.sum() - _v[0] - _v[-1]) / (len(_v) - 2)
                            if _mid <= 0:
                                continue
                            _out[_d[:10]] = (_v[0] / _mid, _v[-1] / _mid, _v[1:-1].max() / _mid)
                        _cs2 = _pdv2.Series({d: x[1] for d, x in _out.items()}).sort_index()
                        _cm2 = _cs2.shift(1).rolling(60, min_periods=40).median()
                        _rel = {d: float(v) for d, v in (_cs2 / _cm2).items() if v == v and _cm2[d] > 0}
                        _vtf[_tag] = (_out, _rel)
                except Exception:
                    log.debug("vol30/vol60 skipped", exc_info=True)
                _r2 = lambda x: round(float(x), 2) if x is not None else None
                for _b in result:
                    _x = _vr.get(str(_b.get("date"))[:10])
                    for _tag, (_out, _rel) in _vtf.items():
                        _y = _out.get(str(_b.get("date"))[:10])
                        _b[f"{_tag}_o"] = _r2(_y[0]) if _y else None
                        _b[f"{_tag}_c"] = _r2(_y[1]) if _y else None
                        _b[f"{_tag}_m"] = _r2(_y[2]) if _y else None
                        _cr2 = _rel.get(str(_b.get("date"))[:10])
                        _b[f"{_tag}_crel"] = round(_cr2, 2) if _cr2 is not None else None
                    _b["vol_evt_x"] = _r1(_x[0]) if _x else None
                    _b["vol_close_x"] = _r1(_x[1]) if _x else None
                    _b["vol_mid_x"] = _r1(_x[2]) if _x else None
                    # O (user 2026-10-10): the FIRST 15m bar ÷ middle-bar mean — the opening
                    # counterpart of close_x, same denominator
                    _b["vol_open_x"] = _r1(_x[3]) if _x else None
                    _b["vol_close_rel"] = _crel.get(str(_b.get("date"))[:10])
                    _b["vol_open_qrel"] = _oqr.get(str(_b.get("date"))[:10])
                    _b["vol_mid_qrel"] = _mqr.get(str(_b.get("date"))[:10])
                # 🔄 TURN% (TURN_PCT_V1, 2026-10-11): chance the bar is a 3-bar pivot (high or low),
                # location × 15m state — turn_pct.py is the single implementation for every surface.
                try:
                    import numpy as _npt
                    import turn_pct as _tp
                    _rs = sorted(_rows, key=lambda r: r[0])
                    _cprev = {r[0][:10]: (_rs[i - 1][2] if i > 0 else None) for i, r in enumerate(_rs)}
                    _ds = [str(_b.get("date"))[:10] for _b in result]
                    _get = lambda d, j: (_vr.get(d) or (None,) * 4)[j]
                    _f = lambda v: float(v) if v is not None else _npt.nan
                    _o = [_f(_get(d, 3)) for d in _ds]; _c = [_f(_get(d, 1)) for d in _ds]; _m = [_f(_get(d, 2)) for d in _ds]
                    _cr = [_f(_crel_raw.get(d)) for d in _ds]; _cp = [_f(_cprev.get(d)) for d in _ds]
                    # location from the SAME daily rows the nightly store uses (the display bars carry unrounded highs such as
                    # 53.995 vs the DB's 53.99, which flipped a 'new 10-day high' tie on BAC 2025-11-10); a bar the DB
                    # does not have yet (today's live bar) falls back to the display values.
                    from studio.paths import ANALYTICS_DB as _ADB0
                    from studio.db import UNIVERSE_PRIORITY_SQL as _UPS0
                    _ca0 = _dkv.connect(_ADB0, read_only=True)
                    _hlc = {r[0]: r[1:] for r in _ca0.execute(f"""SELECT CAST(date AS VARCHAR)[:10] d, high, low, close FROM bars
                            WHERE ticker = ? AND universe <> 'index'
                            QUALIFY row_number() OVER (PARTITION BY date ORDER BY {_UPS0}) = 1""", [ticker.upper()]).fetchall()}
                    _ca0.close()
                    _hl = [(_hlc.get(d) or (_b.get("high"), _b.get("low"), _b.get("close"))) for d, _b in zip(_ds, result)]
                    _st = _tp.location_codes([x[0] for x in _hl], [x[1] for x in _hl], [x[2] for x in _hl])
                    _pct, _base, _mult = _tp.turn_pct(_st, _tp.state_codes(_o, _c, _m, _cr, _cp))
                    for _b, _p, _bs, _mu in zip(result, _pct, _base, _mult):
                        if _p == _p:
                            _b["turn_pct"] = int(_p); _b["turn_base"] = int(_bs); _b["turn_x"] = float(_mu)
                    # 🔄+ TURN%+ (TURN_BOOST_V1): TURN% + bar anatomy + RSI/CCI + 1H/4H state, same module.
                    # Inputs read from the same DB rows the nightly store reads, never from the display bars.
                    _p0, _ = _tp.turn_p(_st, _tp.state_codes(_o, _c, _m, _cr, _cp))
                    import pandas as _pdt
                    from studio.paths import ANALYTICS_DB as _ADB
                    from studio.db import UNIVERSE_PRIORITY_SQL as _UPS
                    _ca = _dkv.connect(_ADB, read_only=True)
                    _dd = _ca.execute(f"""SELECT CAST(date AS VARCHAR)[:10] d, open, high, low, close, atr_14, rsi_14,
                            coalesce(rsi2_state, '') rsi2, cci_20 FROM bars WHERE ticker = ? AND universe <> 'index'
                            QUALIFY row_number() OVER (PARTITION BY date ORDER BY {_UPS}) = 1 ORDER BY date""",
                                      [ticker.upper()]).fetchdf()
                    _ca.close()
                    _dd["pc"] = _dd.close.shift(1)
                    for _tfi in ("1h", "4h"):
                        _ci = _dkv.connect(_tfp(_tfi), read_only=True)
                        _ii = _ci.execute(_tp.INTRADAY_DAY_SQL.format(where="ticker = ?"), [ticker.upper()]).fetchdf()
                        _ci.close()
                        _dd = _dd.merge(_ii.drop(columns=["ticker"]).rename(columns=lambda k: k if k == "d" else f"{k}_{_tfi}"),
                                        on="d", how="left")
                    _dd = _pdt.DataFrame({"d": _ds}).merge(_dd, on="d", how="left")
                    _F = _tp.plus_features(_dd.open, _dd.high, _dd.low, _dd.close, _dd.pc, _dd.atr_14, _dd.rsi_14,
                                           _dd.rsi2.fillna(""), _dd.cci_20, _dd.rsi_last_1h, _dd.rsi_last_4h,
                                           _dd.rsi_min_1h, _dd.rev_1h, _dd.rev_4h, _dd.green_last_1h)
                    _pp, _px = _tp.turn_plus(_st, _p0, _F)
                    _have = _dd.close.notna().to_numpy()
                    for _b, _v, _vx, _h in zip(result, _pp, _px, _have):
                        if _v == _v and _h:
                            _b["turn_plus"] = int(_v); _b["turn_plus_x"] = float(_vx)
                    # 🔄30m / 🔄1H (TURN_TF_V1): the same TURN% on the 💥30m / 💥1H cells
                    for _tag, _ttf in (("vol30", "30m"), ("vol60", "1h")):
                        if _tag not in _vtf:
                            continue
                        _out2, _rel2 = _vtf[_tag]
                        _dsort = sorted(_out2)
                        _prev2 = {d: (_out2[_dsort[i - 1]][1] if i > 0 else None) for i, d in enumerate(_dsort)}
                        _g2 = lambda d, j: (_out2.get(d) or (None,) * 3)[j]
                        _sx = _tp.tf_state_codes([_f(_g2(d, 0)) for d in _ds], [_f(_g2(d, 1)) for d in _ds],
                                                 [_f(_g2(d, 2)) for d in _ds], [_f(_rel2.get(d)) for d in _ds],
                                                 [_f(_prev2.get(d)) for d in _ds], _ttf)
                        _p2, _b2, _m2 = _tp.tf_turn_pct(_st, _sx, _ttf)
                        _pre = "turn30" if _ttf == "30m" else "turn60"
                        for _b, _p, _bs, _mu in zip(result, _p2, _b2, _m2):
                            if _p == _p:
                                _b[f"{_pre}_pct"] = int(_p); _b[f"{_pre}_x"] = float(_mu)
                        # 🔄+30m / 🔄+1H (TURN_PLUS_TF_V1): the 🔄+ layer on this TF's base, same bar features _F
                        _pt = _tp.tf_turn_p(_st, _sx, _ttf)
                        _pp2, _px2 = _tp.turn_plus(_st, _pt, _F, model=_tp.plus_tf_model()[_ttf])
                        for _b, _v, _vx, _h in zip(result, _pp2, _px2, _have):
                            if _v == _v and _h:
                                _b[f"{_pre}_plus"] = int(_v); _b[f"{_pre}_plus_x"] = float(_vx)
                except Exception:
                    log.debug("turn_pct skipped", exc_info=True)
            except Exception:
                log.debug("vol-event ratio skipped", exc_info=True)
        # 📐 divergence per bar (2026-07-28) — the same edge_replay masks the backtest uses,
        # so the chart row and the Replay numbers can never drift apart.
        try:
            import numpy as _np
            import edge_replay as _ERD
            # ONLY read an ALREADY-WARM frame. Calling _frame() unguarded made every chart
            # load able to trigger a full edge-frame build (minutes) — a single Superchart
            # open could hang the whole app. The Edge board / Ultra warm the frame anyway,
            # so the row fills in once it is up; until then it just stays empty.
            if (60, 3_000_000) not in _ERD._CACHE:
                raise RuntimeError("edge frame cold — skip divergence flags")
            _g, _ = _ERD._frame(60, 3_000_000)
            _gg = _g.get(ticker.upper())
            if _gg is not None and len(_gg):
                _bd = {}
                _dts = _gg["date"].astype(str).str[:10].to_numpy()
                for _c, _k in (("E_rsidiv_rs", "div_buy"), ("E_rsidiv_rs_deep", "div_deep"),
                               ("div_top", "div_top")):
                    if _c in _gg.columns:
                        _v = _gg[_c].to_numpy(bool)
                        for _i in _np.nonzero(_v)[0]:
                            _bd.setdefault(_dts[_i], {})[_k] = True
                # graduated stages (1 raw · 2 in-zone but BLOCKED by the RS gate · 3 signal ·
                # 4 deep) for both oscillators, plus the pivot value, so the chart row can show
                # the whole funnel instead of only the rare completion.
                for _c, _k in (("dvr_b", "dvr_b"), ("dvr_t", "dvr_t"),
                               ("dvc_b", "dvc_b"), ("dvc_t", "dvc_t")):
                    if _c in _gg.columns:
                        _v = _gg[_c].to_numpy()
                        for _i in _np.nonzero(_v)[0]:
                            _bd.setdefault(_dts[_i], {})[_k] = int(_v[_i])
                for _c, _k in (("dv_rsi_lo", "dv_rlo"), ("dv_rsi_hi", "dv_rhi"),
                               ("dv_cci_lo", "dv_clo"), ("dv_cci_hi", "dv_chi")):
                    if _c in _gg.columns:
                        _v = _gg[_c].to_numpy(float)
                        for _i in _np.nonzero(_np.isfinite(_v))[0]:
                            _bd.setdefault(_dts[_i], {})[_k] = round(float(_v[_i]), 1)
                if "rs_intact" in _gg.columns:
                    _rsv = _gg["rs_intact"].to_numpy(bool)
                    for _d in list(_bd):
                        _w = _np.nonzero(_dts == _d)[0]
                        if len(_w):
                            _bd[_d]["dv_rs"] = bool(_rsv[_w[0]])
                for _b in result:
                    _f = _bd.get(str(_b.get("date"))[:10])
                    if _f:
                        _b.update(_f)
        except Exception:
            log.debug("divergence per-bar flags skipped", exc_info=True)

    # ── 🧬 SEQ fires per bar (2026-07-20): frozen-OOS 3/4-bar robust-sequence completions,
    # same quality gate as the Ultra 🧬SEQ chip (OOS✓ · depth≥3 · win≥60 · ps_med>0).
    if tf == "1d" and _disp:
        try:
            from seq_scan import ticker_seq_hits
            _sqm = ticker_seq_hits(ticker.upper())
            for _b in result:
                _s = _sqm.get(str(_b.get("date"))[:10])
                if _s:
                    _b["seq34"] = _s
        except Exception:
            log.debug("seq34 attach skipped", exc_info=True)

    # ── CONF score per bar (2026-07-21): the all-vs-all confluence ranker — 812
    # dual-gate-qualified signal pairs aggregated per bar (validated: monotone decile
    # ladder D0 −3.07% → D9 +3.63%, both 5%-tails era-robust all 6 years).
    # SACHOKI_BARS_ONLY (2026-12-09): skipped in the nightly 1D delta worker. Neither CONF nor the ⚖️ EV built on it
    # has a column in `bars` (_bar_to_db_row keeps DB columns only), so the worker computed them and threw them away —
    # ~2/3 of its wall time. Every EV reader uses data/evidence.parquet (evidence_build.py scores CONF itself, after
    # the insert). Verified: DB rows identical with and without this block.
    if tf == "1d" and os.environ.get("SACHOKI_BARS_ONLY") != "1":
        try:
            from conf_score import compute as _confc, needed_raw_columns as _confcols
            import duckdb as _dk
            _raw = _confcols()
            _rawsel = ", ".join(f'coalesce(CAST("{c2}" AS TINYINT),0) AS "{c2}"' for c2 in _raw)
            _ac = _dk.connect(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                           "data", "studio_analytics.duckdb"), read_only=True)
            from studio.fill_paths import bars_con as _fbc; _ac = _fbc(_ac, ticker)
            _cdf = _ac.execute(f"""WITH r AS (SELECT ticker, date, open, close, rsi_14, cci_20,
                coalesce(t_sig,'') tt, coalesce(z_sig,'') zz, coalesce(l_sig,'') ll,
                coalesce(bar_gap_class,'') gap, coalesce(vol_bucket,'') vb,
                coalesce(wyc_phase,'') wp,
                coalesce(setup_tokens,'') sut, coalesce(context_tokens,'') cxt, {_rawsel},
                row_number() OVER (PARTITION BY ticker,date ORDER BY universe) rn
                FROM bars WHERE ticker = ?)
                SELECT * EXCLUDE rn FROM r WHERE rn = 1 ORDER BY date""",
                [ticker.upper()]).fetchdf()
            _ac.close()
            if len(_cdf) >= 30:
                _sc, _det, _ext, _extd = _confc(_cdf, with_ext=True)
                _cmap = {}
                for _i2, _d2 in enumerate(_cdf["date"]):
                    _cmap[str(_d2)[:10]] = (float(_sc[_i2]), _det[_i2], float(_ext[_i2]), _extd[_i2])
                for _b in result:
                    _v = _cmap.get(str(_b.get("date"))[:10])
                    if not _v:
                        continue
                    if _v[0] != 0:
                        _b["conf"] = round(_v[0], 1)
                        if _v[1]:
                            _b["conf_top"] = _v[1]
                    elif _v[2] != 0:
                        # gray info-only tier (unvalidated sub-threshold cells) — shown
                        # only where the validated core is silent
                        _b["conf_ext"] = round(_v[2], 1)
                        if _v[3]:
                            _b["conf_ext_top"] = _v[3]
                # 📉CONF20 row removed 2026-12-09 (user): display only, unused; conf20.py stays for the sealed CONF20_FWD_V1 read
        except Exception:
            log.debug("conf attach skipped", exc_info=True)

    # ── 🟢 REV-buy / 🔵 BRK-buy flags (validated 2026-07-18, zones.py) ───────────────────
    # The actionable output of the two-zone study. Per-bar, causal (uses only this bar + past).
    #   REV-buy  = bounce off oversold (min-5 RSI <38, RSI now 30-55, up bar) + LOW beta (≤13).
    #             Reversal zone +0.62% base; beta-low bin +1.05%/win~50%/5-6yr (best robust rule;
    #             HIGH momentum scores are the trap here — buy the beaten-down bounce, not the run).
    #   BRK-buy  = RSI crosses 50 UP + up bar + LOW turbo (≤28). Breakout zone is weaker (+0.18%);
    #             turbo-low bin +0.58%/5-6yr (again: high turbo = already extended = weak forward).
    try:
        _rsis = [float(b.get("rsi") or 0) for b in result]
        _cls  = [float(b.get("close") or 0) for b in result]
        for _i in range(len(result)):
            _rev = _brk = False
            if _i >= 1 and _cls[_i] > 0 and _cls[_i - 1] > 0:
                _r, _rp = _rsis[_i], _rsis[_i - 1]
                _min5 = min(_rsis[max(0, _i - 4):_i + 1])
                _up = _cls[_i] > _cls[_i - 1]
                _beta = float(result[_i].get("beta_score") or 0)
                _turbo = float(result[_i].get("turbo_score") or 0)
                if _min5 < 38 and 30 <= _r <= 55 and _up and _beta <= 13:
                    _rev = True
                if _rp < 50 <= _r and _up and _turbo <= 28:
                    _brk = True
            result[_i]["rev_buy"] = _rev
            result[_i]["brk_buy"] = _brk
    except Exception:
        for _b in result:
            _b.setdefault("rev_buy", False); _b.setdefault("brk_buy", False)

    # ── ⏱️ MTF echo on the 🟢REV flag (validated 2026-07-19, conf_tf.py, n=328k/6yr) ─────
    # A daily REV-buy whose oversold-turn ALSO printed on 4H or 1H (same day or D-1) is the
    # real thing (+1.17%/win46 both-TF, +1.09 any, 6/6yr); one with NO intraday echo is a
    # validated VETO (−1.07%/win39, 0/6yr). Daily view only; intraday DBs are nightly, so
    # today's forming day may lack echo data — D-1 still covers it. Best-effort.
    if tf == "1d" and _disp:
        try:
            import duckdb as _dk
            from studio.paths import db_path as _dbp
            _rev_sets: list = []                 # per-TF REV-turn day sets: 4h, 1h, 15m
            for _tfdb in ("4h", "1h", "15m"):
                _s: set = set()
                try:
                    _c = _dk.connect(_dbp(f"studio_{_tfdb}.duckdb"), read_only=True)
                    _idf = _c.execute(
                        "SELECT date, close, rsi_14 FROM bars WHERE ticker = ? AND close >= 5 "
                        "ORDER BY date", [ticker.upper()]).fetchdf()
                    _c.close()
                    if len(_idf) >= 6:
                        _rs = _idf["rsi_14"].to_numpy(float); _cl = _idf["close"].to_numpy(float)
                        _m5 = pd.Series(_rs).rolling(5, min_periods=2).min().shift(1).to_numpy()
                        _up = np.concatenate([[False], _cl[1:] > _cl[:-1]])
                        _ri = np.concatenate([[False], _rs[1:] > _rs[:-1]])
                        _mm = (_m5 < 38) & (_rs >= 30) & (_rs <= 55) & _up & _ri
                        _mm[np.isnan(_m5) | np.isnan(_rs)] = False
                        _s = {str(x)[:10] for x in _idf["date"][_mm]}
                except Exception:
                    pass
                _rev_sets.append(_s)
            _rev_days = _rev_sets[0] | _rev_sets[1]      # echo on the 🟢REV flag: 4h/1h (validated def)
            for _i, _b in enumerate(result):
                _d0 = str(_b.get("date"))[:10]
                _d1 = str(result[_i - 1].get("date"))[:10] if _i > 0 else ""
                # ⏱ intraday-leads marker (validated 2026-07-19, lead4h.py): a 4H REV-trigger
                # fired DURING this daily bar — the early intraday entry existed. Entering on
                # the 4H trigger instead of the daily close: +0.84pp mean, 6/6yr (n=244k).
                if _d0 in _rev_sets[0]:
                    _b["h4_rev_today"] = True
                if _d0 in _rev_sets[1]:
                    _b["h1_rev_today"] = True
                if _b.get("rev_buy") and _rev_days:
                    _b["mtf_echo"] = (_d0 in _rev_days) or (_d1 in _rev_days)
                # ①②③ turn-echo (2026-07-19, turn_echo.py): on ANY loose daily up-turn
                # (close up + RSI rising + RSI<55 — no depth requirement, the AMD-type case),
                # how many intraday TFs printed the strict REV-turn on D or D-1.
                try:
                    _rsi_now = float(_b.get("rsi") or 0)
                    _rsi_prev = float(result[_i - 1].get("rsi") or 0) if _i > 0 else 0
                    _cl_now = float(_b.get("close") or 0)
                    _cl_prev = float(result[_i - 1].get("close") or 0) if _i > 0 else 0
                    if _i > 0 and _cl_now > _cl_prev and _rsi_now > _rsi_prev and _rsi_now < 55:
                        _n = sum(1 for _s in _rev_sets if (_d0 in _s) or (_d1 in _s))
                        if _n > 0:
                            _b["turn_echo_n"] = _n
                except Exception:
                    pass
        except Exception:
            log.debug("mtf echo annotate skipped", exc_info=True)

        # ── 0-3 MTF SCORE confirmation (validated 2026-07-19, score_conf3.py, n=452k/6yr) ──
        # On a bar where the DAILY buy_score>=60 ("1D score is good"), count how many intraday
        # TFs (4h/1h/15m) ALSO printed buy_score>=60 on D or D-1. Monotone ladder:
        #   0/3 → −2.10%/med−10.2/win36/0-6yr = HARD SKIP · ≥1 → +1.3…+1.6, 5-6/6yr.
        # 15m adds nothing on the positive side but rescues false vetoes + sharpens the 0-veto.
        # 4h/1h read the stored prebreak_v2; 15m computes it on the fly (column empty there).
        try:
            import duckdb as _dk
            from studio.paths import db_path as _idbp
            from prebreak_v2 import prebreak_v2_score_sql as _pv2sql
            _BS = ("LEAST(GREATEST((1.5*LEAST(GREATEST(COALESCE({v2},0),0),27)"
                   " + 12*(CASE WHEN upper(COALESCE(vol_bucket,''))='B' THEN 1 ELSE 0 END)"
                   " + 0.9*GREATEST(0, 55-COALESCE(rsi_14,50)))*1.3, 0), 100)")
            def _veto(v2col):
                _b = _BS.format(v2=v2col)
                return (f"CASE WHEN rsi_14>=60 THEN LEAST({_b},20) "
                        f"WHEN rsi_14<28 THEN LEAST({_b},60) ELSE {_b} END")
            _conf_sets = []
            for _tfdb, _v2c in (("4h", "prebreak_v2"), ("1h", "prebreak_v2"),
                                ("15m", f"({_pv2sql()})")):
                try:
                    _c = _dk.connect(_idbp(f"studio_{_tfdb}.duckdb"), read_only=True)
                    _df = _c.execute(
                        f"SELECT DISTINCT strftime(CAST(date AS TIMESTAMP),'%Y-%m-%d') d "
                        f"FROM bars WHERE ticker = ? AND close >= 5 AND ({_veto(_v2c)}) >= 60",
                        [ticker.upper()]).fetchdf()
                    _c.close()
                    _conf_sets.append(set(_df["d"]))
                except Exception:
                    _conf_sets.append(set())
            # daily buy_score per day (stored historically since 2026-07-18)
            _ac = _dk.connect(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                           "data", "studio_analytics.duckdb"), read_only=True)
            from studio.fill_paths import bars_con as _fbc; _ac = _fbc(_ac, ticker)
            _bs_df = _ac.execute(
                "SELECT strftime(CAST(date AS TIMESTAMP),'%Y-%m-%d') d, max(buy_score) b "
                "FROM bars WHERE ticker = ? GROUP BY 1", [ticker.upper()]).fetchdf()
            _ac.close()
            _bsmap = dict(zip(_bs_df["d"], _bs_df["b"]))
            for _i, _b in enumerate(result):
                _d0 = str(_b.get("date"))[:10]
                _bsv = _bsmap.get(_d0)
                if _bsv is not None and _bsv == _bsv:   # NaN-guard: fresh rows have
                    _b["buy_score"] = float(_bsv)        # NULL buy_score until the nightly
                                                          # score backfill (JSON rejects NaN)
                if _bsv is None or _bsv < 60:
                    continue
                _d1 = str(result[_i - 1].get("date"))[:10] if _i > 0 else ""
                _b["mtf_score_conf"] = sum(
                    1 for _s in _conf_sets if (_d0 in _s) or (_d1 in _s))
        except Exception:
            log.debug("mtf score-conf annotate skipped", exc_info=True)

        # ── ⤴/⤵ preceding-sequence context on BUY signals (2026-07-20 redesign) ────────
        # Per fire bar: its PRECEDING 2-4 bars' tokens (coarse T/Z + fine T/Z+L) looked up
        # in the era-consistent conditioner table (buyseq_context.json). Strongest |lift|.
        try:
            from buyseq_context import make_tokens as _mkt, lookup as _ctxlk, lookup_ensemble as _ctxens
            _cts, _fts = [], []
            _lys = {k: [] for k in ("sx", "bw", "gr", "q5", "vb")}
            for _b in result:
                _zt = _b.get("_zt") or ("", "")
                _c, _f = _mkt(str(_zt[0]), str(_zt[1]), str(_b.get("l_sig") or ""))
                _cts.append(_c); _fts.append(_f)
                _ly = _b.get("_ly") or ("", "", "", "", "")
                for _k, _v in zip(("sx", "bw", "gr", "q5", "vb"), _ly):
                    _lys[_k].append(str(_v))
            for _i, _b in enumerate(result):
                if _i < 1:
                    continue
                _sigs = []
                if _b.get("rev_buy"): _sigs.append("rev")
                if _b.get("brk_buy"): _sigs.append("brk")
                if _b.get("h4_rev_today"): _sigs.append("h4")
                if str(_b.get("l_sig") or "") == "L34" and float(_b.get("close") or 0) < float(_b.get("open") or 0):
                    _sigs.append("lh")
                if _b.get("edges"): _sigs.append("ea")
                if _b.get("fly"): _sigs.append("fly")
                if _b.get("fly_fresh"): _sigs.append("flyf")
                if _b.get("mtf_score_conf") is not None: _sigs.append("score")
                if _b.get("turn_echo_n"): _sigs.append("turn")
                if _b.get("h1_rev_today"): _sigs.append("h1")
                _sigs.append("anyb")   # per-bar mini-forecast: every bar gets a look
                _lo = max(0, _i - 3)
                # sequence ends ON this bar (2026-07-20e user fix)
                _layers = {"c": _cts[_lo:_i + 1], "f": _fts[_lo:_i + 1]}
                for _k in ("sx", "bw", "gr", "q5", "vb"):
                    _layers[_k] = _lys[_k][_lo:_i + 1]
                _hit = _ctxlk(_layers, _sigs)
                if _hit:
                    _b["seq_ctx"] = _hit
                # ENS row (separate, does not touch the SEQ winner chip): consensus
                # across ALL layers' verdicts — "how many independent languages agree".
                _ens = _ctxens(_layers, _sigs)
                if _ens:
                    _b["seq_ens"] = _ens
            for _b in result:
                _b.pop("_zt", None); _b.pop("_ly", None)
        except Exception:
            log.debug("seq_ctx annotate skipped", exc_info=True)

    # UI-key alias mirror (2026-09-24): this function writes the DB storage-convention keys
    # (sig_best, sig_bias_up, sig_vol_5x, g1p, …) into each bar dict — the SAME convention the
    # nightly-built studio DB uses. Ultra's DB-instant scan (studio/ultra_db_scan.py) renames
    # those into the SIG_GROUPS/V4 UI-key convention (best_sig, bias_up, vol_spike_5x, gog_g1p,
    # …) via _UI_KEY_TO_DB_COL before handing rows to the frontend — but THIS endpoint never
    # did, so every V4 custom fn reading `row.best_sig` etc. silently read undefined on every
    # Superchart bar. Confirmed 2026-09-24 (user: ICE showed V4=160 on Ultra vs 45 on Superchart
    # for the same day) — this was the exact, long-documented "base signal families under-fire
    # on Superchart" gap (see the caveat next to barsV4 in SuperchartPanel.jsx), not a rounding
    # or display issue. Mirroring both names onto every bar, reusing Ultra's OWN alias table so
    # the two surfaces can never drift apart again, closes it for every family that table covers
    # (VABS, Wyckoff VABS, combo/2809, F/G, WLNBB/TZ_WLNBB L-flags, wick X, ULTRA v2, delta/CISD/
    # PARA, PREUP/PREDN, GOG context, B/F-family, …). SHAPE/PV/LBAL/LVX/OVD/VOL7/RANK/EDGE/SEQ
    # were never affected — they already share one backend store across both surfaces.
    try:
        from studio.ultra_db_scan import _UI_KEY_TO_DB_COL
        for _b in result:
            for _ui_key, _db_col in _UI_KEY_TO_DB_COL.items():
                if _ui_key not in _b and _db_col in _b:
                    _b[_ui_key] = _b[_db_col]
    except Exception:
        log.debug("UI-key alias mirror skipped", exc_info=True)

    # Field-name aliases the V4 catalog reads under Ultra's names (2026-10-07, found when bearish keys got −5 and
    # the stored V4 history — built from the DB under these names — stopped matching the Superchart). This
    # endpoint emits sig_price_gt_200 / bar_line5 / sig_cisd_plus_struct / tz, the catalog reads price_gt_200 /
    # tz_wlnbb_bar_line5 / cisd_plus_struct / tz_sig. setdefault only — no existing key is touched.
    try:
        for _b in result:
            for _lvl in ("20", "50", "89", "200"):
                for _side in ("gt", "lt"):
                    _src = f"sig_price_{_side}_{_lvl}"
                    if _src in _b:
                        _b.setdefault(f"price_{_side}_{_lvl}", _b[_src])
            for _k in ("cisd_plus_struct", "cisd_minus_struct"):
                if f"sig_{_k}" in _b:
                    _b.setdefault(_k, _b[f"sig_{_k}"])
            for _k in ("bar_line5", "bar_body_wick", "bar_gap_range"):
                if _k in _b:
                    _b.setdefault(f"tz_wlnbb_{_k}", _b[_k])
            if _b.get("tz"):
                _b.setdefault("tz_sig", _b["tz"])
    except Exception:
        log.debug("V4 field-name aliases skipped", exc_info=True)

    # T/Z + L-code derived flags (2026-09-24, found while re-checking the ICE gap after the
    # mirror above: user still saw 115 on Ultra vs 90 on Superchart). _UI_KEY_TO_DB_COL has no
    # entries for these because the DB stores them as one-hot booleans per state (sig_t1 …
    # sig_t12, sig_t1g, sig_t2g, sig_z1 … sig_z12, sig_z1g, sig_z2g), computed at nightly-build
    # time from the SAME single state string this endpoint already carries as `tz` (e.g. "T1",
    # "T1G", "Z11"). ultra_db_scan.py's own `_filter_key()` documents the exact naming
    # (sig_t2g → tz_t2g, bare "sig_t"/"sig_z" → tz_any_t/tz_any_z) — ported here as a direct
    # derivation instead of a rename, since Superchart never had one-hot columns to rename FROM.
    # `tz_wlnbb_l_signal` (the L-code family: _wl_l1…l6/_wl_l34/_wl_l46) is a straight alias of
    # the `l_sig` field this endpoint already computes (confirmed at main.py:5733 etc.) — same
    # value, just read under Ultra's field name.
    _TZ_T_STATES = ["T1", "T2", "T3", "T4", "T5", "T6", "T9", "T10", "T11", "T12", "T1G", "T2G"]
    _TZ_Z_STATES = ["Z1", "Z2", "Z3", "Z4", "Z5", "Z6", "Z7", "Z9", "Z10", "Z11", "Z12", "Z1G", "Z2G"]
    for _b in result:
        _tz_s = str(_b.get("tz") or "")
        if _tz_s.startswith("T"):
            _b["tz_any_t"] = 1
            if _tz_s in _TZ_T_STATES:
                _b["tz_t" + _tz_s[1:].lower()] = 1
        elif _tz_s.startswith("Z"):
            _b["tz_any_z"] = 1
            if _tz_s in _TZ_Z_STATES:
                _b["tz_z" + _tz_s[1:].lower()] = 1
        if "l_sig" in _b and "tz_wlnbb_l_signal" not in _b:
            _b["tz_wlnbb_l_signal"] = _b["l_sig"]

    # Studio-DB fields Ultra reads but this endpoint never carried (2026-09-27, found by the
    # TURN·58 parity check: UBER 2026-09-10 counted 23 here vs 28 on the same rows in history).
    # Ultra's latest-bar row takes these straight from `bars` (ultra_db_scan._row_to_dict:
    # composite_full_suffix → tz_wlnbb_full_suffix, bar_gap_range → tz_wlnbb_bar_gap_range, and the
    # l34/l43/l22 chart flags). Without them the _gr_* / _cl_* / _pen_* / l34 / _l_any chips never
    # fired on Superchart. setdefault only — a value this endpoint already computed wins.
    if tf == "1d" and result:
        try:
            import duckdb as _dk2
            _ac2 = _dk2.connect(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                             "data", "studio_analytics.duckdb"), read_only=True)
            from studio.fill_paths import bars_con as _fbc; _ac2 = _fbc(_ac2, ticker)
            _fx = _ac2.execute("""WITH r AS (SELECT date, bar_gap_range, composite_full_suffix, full_suffix,
                    l34, l43, l22, be_dn, bf_sell, bo_dn, bx_dn, row_number() OVER (PARTITION BY ticker, date ORDER BY universe) rn
                    FROM bars WHERE ticker = ?)
                SELECT * EXCLUDE rn FROM r WHERE rn = 1""", [ticker.upper()]).fetchall()
            _ac2.close()
            _fmap = {str(r[0])[:10]: r[1:] for r in _fx}
            for _b in result:
                _v = _fmap.get(str(_b.get("date"))[:10])
                if not _v:
                    continue
                _gr, _cfs, _fs, _l34, _l43, _l22, _bedn, _bfs, _bodn, _bxdn = _v
                if _gr:
                    _b.setdefault("tz_wlnbb_bar_gap_range", str(_gr))
                if _cfs or _fs:
                    _b.setdefault("tz_wlnbb_full_suffix", str(_cfs or _fs))
                for _k, _x in (("l34", _l34), ("l43", _l43), ("l22", _l22)):
                    if _x is not None:
                        _b.setdefault(_k, int(bool(_x)))
                # ⟲ROW parity (2026-09-28, ROWSEQ_V1): this endpoint sends bf_sell as None, so 4BF↓
                # never fired in the Superchart catalog while history (and Ultra) read it from `bars`.
                # Filled only when absent/None — never overrides a computed value.
                if _bfs is not None and _b.get("bf_sell") is None:
                    _b["bf_sell"] = int(bool(_bfs))
                # Studio-DB copies of BO↓/BX↓/BE↓ for ⟲ROW (lib/rowSeq.js), whose frozen BREAK features
                # were learned on `bars`. Until 2026-09-28 the live bo_dn/bx_dn/be_dn were all VBO↓ (the
                # _UI_KEY_TO_DB_COL alias bug, fixed in studio/ultra_db_scan.py); they now match `bars`
                # and these copies are redundant but harmless.
                for _k, _x in (("_db_bo_dn", _bodn), ("_db_bx_dn", _bxdn), ("_db_be_dn", _bedn)):
                    if _x is not None:
                        _b[_k] = int(bool(_x))
        except Exception:
            log.debug("studio-DB field merge skipped", exc_info=True)

    # DU/PU/PUP/PUU/DUU/DUP (user's Pine, 2026-10-14): the P/D EMA-cross family with RSI + follow-through
    # context, computed live on the ticker's FULL daily history (the sequences carry unbounded memory,
    # a DU arms them until a PU), same pd_seq.compute as the nightly store the Ultra rows read.
    if tf == "1d" and result and _disp:
        try:
            import duckdb as _dkp
            import pd_seq as _pds
            _cp = _dkp.connect(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                            "data", "studio_analytics.duckdb"), read_only=True)
            from studio.fill_paths import bars_con as _fbc; _cp = _fbc(_cp, ticker)
            _pdf = _cp.execute("""WITH r AS (SELECT date, open, close, row_number() OVER (PARTITION BY ticker, date ORDER BY universe) rn
                FROM bars WHERE ticker = ?) SELECT CAST(date AS VARCHAR) date, open, close FROM r WHERE rn = 1 ORDER BY 1""", [ticker.upper()]).fetchdf()
            _cp.close()
            if len(_pdf) >= 30:
                _fl = _pds.compute(_pdf["open"].to_numpy(float), _pdf["close"].to_numpy(float))
                _bl, _br = _pds.labels(_fl)
                _pmap = {str(d)[:10]: (bl_, br_) for d, bl_, br_ in zip(_pdf["date"], _bl, _br)}
                for _b in result:
                    _v = _pmap.get(str(_b.get("date"))[:10])
                    if _v and (_v[0] or _v[1]):
                        if _v[0]:
                            _b["pd_bull"] = _v[0]
                        if _v[1]:
                            _b["pd_bear"] = _v[1]
        except Exception:
            log.debug("pd_seq attach skipped", exc_info=True)
    # ⚖️ evidence count (BOTTOM_EVIDENCE_V1, 2026-10-13): how many independent validated axes agree in
    # t-2..t — edges, CONF, ▽△ 🔻💪, 4H∧1H echo, 🔄+, volume climax, structure, quality. Reads the
    # fields this endpoint already computed, so it runs last and never changes any of them.
    if tf == "1d" and result and _disp:
        try:
            from evidence import attach_bars as _ev_attach
            _ev_attach(result, ticker)
        except Exception:
            log.debug("evidence attach skipped", exc_info=True)
        # 🔄W / 🔄+W (TURN_W_V1, 2026-10-24): weekly turn-chance RANK 1-10 on the week's last trading day, from the DB's
        # daily rows (same weekly bars as 📶W; the unfinished week is not shown). Ranks, not %, by the user's choice.
        try:
            import turn_pct as _tpw
            import duckdb as _dkw
            from studio.paths import ANALYTICS_DB as _ADBW
            from studio.db import UNIVERSE_PRIORITY_SQL as _UPSW
            _cw = _dkw.connect(_ADBW, read_only=True)
            from studio.fill_paths import bars_con as _fbc; _cw = _fbc(_cw, ticker)
            _wd = _cw.execute(f"""SELECT CAST(date AS VARCHAR)[:10] d, open, high, low, close, volume FROM bars
                    WHERE ticker = ? AND universe <> 'index'
                    QUALIFY row_number() OVER (PARTITION BY date ORDER BY {_UPSW}) = 1 ORDER BY date""", [ticker.upper()]).fetchnumpy()
            _cw.close()
            _tw = _tpw.weekly_turn(_wd["d"], _wd["open"], _wd["high"], _wd["low"], _wd["close"], _wd["volume"])
            _twm = {d: (r0, r1) for d, r0, r1 in zip(_tw.d, _tw.turnw_rank, _tw.turnw_plus_rank)}
            for _b in result:
                _x = _twm.get(str(_b.get("date"))[:10])
                if _x and _x[0] == _x[0]:
                    _b["turnw_rank"] = int(_x[0]); _b["turnw_plus_rank"] = int(_x[1])
        except Exception:
            log.debug("turn-w attach skipped", exc_info=True)
        # ⚡/🌱 run speed (HUMP_V1, 2026-10-24): days a rising run needed to reach +30 %, on that bar — display only.
        try:
            from run_speed import attach_bars as _rs_attach
            _rs_attach(result, ticker)
        except Exception:
            log.debug("run-speed attach skipped", exc_info=True)
        # ⬇ ACC_TR steps (2026-10-25, user "ACC#1 ACC#2 da zolis xazic"): numbered ACC_TR onsets + their zone (onset low)
        try:
            from acc_steps import attach_bars as _acc_attach
            _acc_attach(result, ticker)
        except Exception:
            log.debug("acc-steps attach skipped", exc_info=True)
        # 🅡 RITA (2026-10-25, user): three Pine indicators (BASE/TC early v8 · run-up PB continuation · MTF breakout
        # cycle) ported bar for bar into one row — backend/rita.py. Display layer, unmeasured.
        try:
            from rita import attach_bars as _rita_attach
            _rita_attach(result, ticker)
        except Exception:
            log.debug("rita attach skipped", exc_info=True)
        # ↑/↓ T/Z arrows (2026-12-02, user "isrebi … yvela T da Z signalze"): backend/tz_arrows.py, nightly store from the lake.
        try:
            from tz_arrows import attach_bars as _tza_attach
            _tza_attach(result, ticker)
        except Exception:
            log.debug("tz arrows attach skipped", exc_info=True)
        # TZ W / TZ M rows (2026-12-02, user "calke xazi … W da M isrebi"): weekly / monthly T/Z code + ⚠️ arrow on the period's
        # last trading day — backend/tz_arrows_tf.py, nightly store data/tz_arrows_tf.parquet. Display only (TZ_ARROWS_TF: none passed).
        try:
            from tz_arrows_tf import attach_bars as _tzaf_attach
            _tzaf_attach(result, ticker)
        except Exception:
            log.debug("tz arrows W/M attach skipped", exc_info=True)
        # TZ 4H / TZ 1H rows (2026-12-02, user "ki, samive gaakete"): regular-session 4H / 1H arrow bars of each day with their start
        # time — backend/tz_arrows_intra.py, nightly store data/tz_arrows_intra.parquet (TZ_ARROWS_INTRA; 1H Z6↑ passed, rest ⚠️).
        try:
            from tz_arrows_intra import attach_bars as _tzai_attach
            _tzai_attach(result, ticker)
        except Exception:
            log.debug("tz arrows 4H/1H attach skipped", exc_info=True)
        # 🤫 ყუთი (2026-12-02, user "chartze mianishnebad gamoachine"): a quiet inside bar inside a box after a fall / near the high —
        # the box's first exit leans up (ZONE_DRYUP_V1 / REACC_DRYUP_V1, both 0/4 on returns). backend/quiet_box.py, data/quiet_box.parquet.
        try:
            from quiet_box import attach_bars as _qbox_attach
            _qbox_attach(result, ticker)
        except Exception:
            log.debug("quiet box attach skipped", exc_info=True)
        # 📊 session volume (2026-12-22, user ✅): PM / RTH / AH split of the bar's volume — VOL chip gets "AH" when the ratio known at
        # 16:00 was below the chip's threshold (1D volume includes after-hours, close does not). backend/session_volume.py.
        try:
            from session_volume import attach_bars as _svol_attach
            _svol_attach(result, ticker)
        except Exception:
            log.debug("session volume attach skipped", exc_info=True)
        # POC (2026-12-25, user "ki, daamate POC-is zoli Superchartze"): the price where the regular session traded most and the side the
        # bar closed on — backend/day_poc.py, 1m / 15m bars. Display only (NAKED_POC_V1 0/3 NULL: no magnet, no support).
        try:
            from day_poc import attach_bars as _poc_attach
            _poc_attach(result, ticker)
        except Exception:
            log.debug("day poc attach skipped", exc_info=True)
        # 🧩 STRUCT (2026-12-06, user "es axali signalebi momwons … tableshi erti xazi"): the Superchart 🧩 Struct marks — ▭ base exit,
        # △ triangle break, ╲ sloped pivot line, same direction within 3 bars (STRUCT v2, causal = TradingView '261206 Structure
        # Confluence') — backend/struct_signals.py, nightly store data/struct_signals.parquet (live when the store is older). Display only.
        try:
            from struct_signals import attach_bars as _struct_attach
            _struct_attach(result, ticker)
        except Exception:
            log.debug("struct attach skipped", exc_info=True)
        # 🔺P(HL) (2026-11-04, user "superchartze da tableshic"): on a real-time candidate higher low, the 20-year chance the bar
        # becomes a confirmed HL pivot (and HL → HH), from its 3-bar TZ+L sequence — backend/phl.py. Context only:
        # EDGE_PROBABLE_HL_V1 0/3 NULL (calibrates, but buying on it does not beat the setup average).
        try:
            from phl import attach_bars as _phl_attach
            _phl_attach(result, ticker)
        except Exception:
            log.debug("phl attach skipped", exc_info=True)
        # 🛤 PATH (2026-12-09, user "superchartze chveneba gvinda namdvilad … tableshic"): leg quality of LL → H1 → HL1 → H2 → HL2 and the
        # 20-year share of such LLs that held 120 bars (LL_HL1_PATH_V1 / LL_HL2_PATH_V1) — backend/swing_path.py. Description only:
        # trading the HL / the pullback did not beat a placebo (BOTTOM_STRUCT_TRADE_V1 0/3, PULLBACK_ENTRY_V1 0/10).
        try:
            from swing_path import attach_bars as _spath_attach
            _spath_attach(result, ticker)
        except Exception:
            log.debug("swing path attach skipped", exc_info=True)
        # 〽️ EW (2026-12-11, user "modi exla chvens apps vaswavlot fibonachi … calke xazi … HH, LL, LH, HL … tableshic"): automatic
        # Elliott phase on a causal 2×ATR zigzag, the likely next swing (Elliott rule + its 2004-21 frequency) and the Fibonacci zones of
        # the current leg — backend/elliott.py. Description only: one possible count; FIB_SR_V1 0/2 (Fib levels ≈ any swing level).
        try:
            from elliott import attach_bars as _ew_attach
            _ew_attach(result, ticker)
        except Exception:
            log.debug("elliott attach skipped", exc_info=True)
        # 〰 FURIE (2026-11-04, user): how well the Churchill & Brown formulas (Fourier · heat · wave · Bessel · Legendre) describe the
        # last 32 bars, and how far the last bar sits from them — backend/furie.py. Description only, any tf.
        try:
            from furie import attach_bars as _furie_attach
            _furie_attach(result, ticker)
        except Exception:
            log.debug("furie attach skipped", exc_info=True)
        # 89↺ (2026-11-09, user "89↺ chipi daamate superchartze"): first bar of EMA34 > EMA89 with low < EMA89 < close — backend/
        # ema_reclaim.py. EMA34_89_V1 H3 +0.37 M but audit day-mean +0.17 (KILL on cost), adds 0 on edges (EDGE_X_89R_V1). Display only.
        try:
            from ema_reclaim import attach_bars as _e89r_attach
            _e89r_attach(result, ticker)
        except Exception:
            log.debug("89r attach skipped", exc_info=True)
        # 🏛 TR (2026-11-08, user "rame universaluri gvinda wyckofffivit" → "ki, a gaakete"): symmetric Wyckoff trading range —
        # impulse (BC / SC) → AR box, climax-less drift bases, touch ceiling / floor, Spring / UT / LPS / LPSY / ATTACK / SOS / SOW,
        # name RA / D / A / RD only on the exit bar — backend/tr_range.py (prototype research_out/tr_proto_v1). Display, causal.
        try:
            from tr_range import attach_bars as _tr_attach
            _tr_attach(result, ticker)
        except Exception:
            log.debug("tr attach skipped", exc_info=True)
        # BYY / SYY (2026-11-23, user "ori signali davamatot BYY … SYY … EDGE-s zolshi"): in-zone P89 follow-through within 3 bars —
        # backend/zone_p89_yy.py. Own field b["zyy"] (NOT b["edges"], so Edge filters / Brain / CSV edge logic are untouched). Display only.
        if tf == "1d":
            try:
                from zone_p89_yy import attach_bars as _zyy_attach
                _zyy_attach(result)
            except Exception:
                log.debug("zyy attach skipped", exc_info=True)
        # 📦 BOX (2026-11-08, user "BOX-is gansazgvreba app-shi … BOX + zone retest"): wide high base on this tf's bars — 40-bar
        # range 15-35 %, ≥ 90 % closes > EMA50, EMA50 rising; position L/M/U third, first lower-third close — backend/box_range.py
        try:
            from box_range import attach_bars as _box_attach
            _box_attach(result, ticker)
        except Exception:
            log.debug("box attach skipped", exc_info=True)
        # 〰 RSI coil + 🌊 1H washout (2026-11-12, user "ki, chipad gaakete"): 1D RSI 35-70 coil → push ≥ 55 → retest < 50 → back
        # over 50 (RSI_COIL_RETEST_V1); min 1H RSI over the retest days, 🌊 < 25 (RSI_COIL_MTF_V1 F6) — backend/rsi_coil.py, 1D only
        try:
            from rsi_coil import attach_bars as _rc_attach
            _rc_attach(result, ticker, tf)
        except Exception:
            log.debug("rsi coil attach skipped", exc_info=True)
        # 🔭 big-move odds (2026-12-13, user "ki, pirveli — 🔭 rigi aps davamate da csv-shic"): count of the 4 quiet axes (calming ATR,
        # quiet volume, no recent earnings, deep below the 52-week high) + the 20-year chance of a big move vs the ATR-quintile chance
        # (BIG_MOVE_ANATOMY_V1 ladder) — backend/bigmove_odds.py, 1D only, causal. Odds, NOT a trade signal (more axes = worse stop-trade).
        try:
            from bigmove_odds import attach_bars as _bm_attach
            _bm_attach(result, ticker, tf)
        except Exception:
            log.debug("bigmove odds attach skipped", exc_info=True)
        # ⭐ my favourites row (2026-11-08, user "chveni Sercheuli situaciebi da signalebi … Sesabamis barebSi … romeli emtxveva
        # ertmanets"): saved situations / combinations marked 📊 in Analytics → 📁 Saved; b.fav = ids on this bar — analytics/fav_row.py
        try:
            from analytics.fav_row import attach_bars as _fav_attach
            _fav_attach(result, ticker)
        except Exception:
            log.warning("fav row attach skipped", exc_info=True)   # 2026-11-10: was silent while the ⭐/🎭 rows went empty after a lake rebuild
        # 🕯 W2 (2026-11-04, user screenshots: "wicky gvaqvs jer zemot mere qvemot an piriqit"): opposite dominant wicks on two bars,
        # relative rule (the WICK row's WP↑/WP↓ = Pine 3112_2C needs each wick ≥ 40 % of its bar and each body ≤ 55 %) — backend/wick2.py
        try:
            from wick2 import attach_bars as _w2_attach
            _w2_attach(result, ticker)
        except Exception:
            log.debug("wick2 attach skipped", exc_info=True)
        # 🎚 row scores A / B / C (2026-11-29, user): frozen per-row points (research_out/row_score3), nightly data/row_score.parquet
        try:
            from row_score import attach_bars as _rs_attach
            _rs_attach(result, ticker)
        except Exception:
            log.debug("row score attach skipped", exc_info=True)
        # 📈 E1 (EARN_E123_V1, 2026-10-29, user): earnings reaction ≥ 2.95 ATR over SPY → buy next open; ER = other reaction days.
        # Store data/e1_events.parquet (backend/earn_e1.py, nightly). Display layer, not wired into the Brain.
        try:
            from earn_e1 import attach_bars as _e1_attach
            _e1_attach(result, ticker)
        except Exception:
            log.debug("e1 attach skipped", exc_info=True)
        # ⛰ VBZ (2026-10-22): volume-peak body-zone state per bar — descriptive only (VBB_RETEST_V1 0/8), backend/vbz.py
        try:
            from vbz import attach_bars as _vbz_attach
            _vbz_attach(result, ticker)
        except Exception:
            log.debug("vbz attach skipped", exc_info=True)
        # 📶 TC (2026-10-22): Webull / Trading Central technical-signal mirror — descriptive (TC_EVENTS_V1 0/24), backend/tc_events.py
        try:
            from tc_events import attach_bars as _tc_attach
            _tc_attach(result, ticker)
        except Exception:
            log.debug("tc attach skipped", exc_info=True)
        # ▽△ + HL💪🏆 (2026-10-22, user "csv-shic chavcero"): anatomy verdict, 💪 / 🏆 RS and the higher-low-with-RS
        # flag on every bar — one source for the ▽△ chip, the Superchart CSV and bulk_export. Display only, unmeasured.
        try:
            from anat_hl import attach_bars as _hl_attach
            _hl_attach(result, ticker)
        except Exception:
            log.debug("anat_hl attach skipped", exc_info=True)
        # 🌡️ macro VIX-up (2026-10-23, user "gamoitane da csv shic chacere"): date-level flag from edge_replay —
        # shown as a chip in the CTX row, CSV MACRO_VIX_UP. Report-only context (brain gate_macro_vix).
        try:
            from edge_replay import macro_vix_flags as _mvx
            _mv = _mvx()
            for _b in result:
                _b["macro_vix_up"] = bool(_mv.get(str(_b.get("date"))[:10], False))
        except Exception:
            log.debug("macro_vix attach skipped", exc_info=True)
        # SPY regime (2026-11-28, user "ki, gaakete 1 da 2"): b.spy_up = SPY close > EMA200 — COILFLOOR_AGE_V1 H2 SUPPORTED
        # (Coil-Floor pays in the up-regime, ≈ market in the down-regime); the 🧊CF chip greys on a down day. Display only.
        try:
            from spy_regime import attach_bars as _spy_attach
            _spy_attach(result)
        except Exception:
            log.debug("spy regime attach skipped", exc_info=True)
        # 🌊 MASS-BOTTOM day (2026-10-23, MASS_FIRE_DAY_V1): bottom setups fired on > 32.35 % of liquid names that
        # day — date-level, CTX-row chip + CSV MASS_BOTTOM / MASS_BOTTOM_SHARE. Display only.
        try:
            from edge_replay import mass_bottom_map as _mbm, MASS_BOTTOM_THR as _MBT
            _mb = _mbm()
            if _mb:
                for _b in result:
                    _sh = _mb.get(str(_b.get("date"))[:10])
                    if _sh is not None:
                        _b["mass_bottom_share"] = _sh
                        _b["mass_bottom"] = bool(_sh >= _MBT)
        except Exception:
            log.debug("mass_bottom attach skipped", exc_info=True)
        # 🧩 LS (2026-10-23): combined layer-score percentile per bar (Superchart row under V5), backend/layer_score.py
        try:
            from layer_score import attach_bars as _ls_attach
            _ls_attach(result, ticker)
        except Exception:
            log.debug("layer_score attach skipped", exc_info=True)
        # 🤝 convergence (2026-11-10, user "gansxvavebuli logikebi ert azramde midian … yvela signalma unda miiRos monawileoba"): how many
        # INDEPENDENT signal systems (rows merged when they share logic) point to a bottom / top beyond what RSI × drawdown predicts —
        # backend/convergence.py + convergence_map.json (research_out/convergence_v1). Runs last: it reads every other row's fields.
        try:
            from convergence import attach_bars as _cv_attach
            _cv_attach(result, ticker)
        except Exception:
            log.warning("convergence attach skipped", exc_info=True)
    # Kell cycle / QM / VCP / FLAG (2026-12-25, user "ubralod minda chartze vxedavde am adgilebs da EDGE-s zolSi damimate, Sesabamisi
    # saxelebit") — backend/setup_marks.py, 1D / 1W / 4H / 1H. Own field b["setup_marks"] (NOT b["edges"]). Display only.
    if result and _disp and not _last_only:
        try:
            from setup_marks import attach_bars as _sm_attach
            _sm_attach(result, tf)
        except Exception:
            log.debug("setup marks attach skipped", exc_info=True)
        if tf == "1d":                                 # E200✓ / E200✗ (2026-12-26, user): the return over EMA200 that settles, marked on its day 10
            try:
                from ema200_hold import attach_bars as _e2_attach
                _e2_attach(result, df)
            except Exception:
                log.debug("ema200 hold attach skipped", exc_info=True)
        if tf == "1w":                                 # BOX7 / BOX↑ / BOX↓ (2026-12-27, user): seven weeks in a narrow zone and the weekly close out of it
            try:
                from week_box import attach_bars as _wb_attach
                _wb_attach(result, df)
            except Exception:
                log.debug("week box attach skipped", exc_info=True)
        if tf == "1d":                                 # the same zones on the daily chart, at the last session of each week (2026-12-28, user)
            try:
                from week_box import attach_daily as _wb_daily, attach_exits as _wb_exits
                _wdf = fetch_ohlcv(ticker, interval="1w", bars=150 + _BAR_SIGNALS_WARMUP)
                _wb_daily(result, _wdf)
                _wb_exits(result, df, _wdf)                 # B↑ / B↓ (2026-12-31, user): the first daily close out of the zone
            except Exception:
                log.debug("week box daily attach skipped", exc_info=True)
            try:                                       # DBOX7 / DBOX↑ / DBOX↓ (2026-12-28, user): the same rule on seven daily bars
                from week_box import attach_day_box as _db_attach
                _db_attach(result, df)
            except Exception:
                log.debug("day box attach skipped", exc_info=True)
        try:                                           # EMA° row (2026-12-26, user): slope of EMA20 / 50 / 200 in degrees + the bar it changes sign
            from ema_angle import attach_bars as _ang_attach
            _ang_attach(result, df)
        except Exception:
            log.debug("ema angle attach skipped", exc_info=True)
        try:                                           # FOCUS·PB row (2026-12-27, user): Focus 1-2-3-4 and Pullback P1-P3, the two TradingView scripts, in one row
            from step_row import attach_bars as _step_attach
            _step_attach(result, df, tf)
        except Exception:
            log.debug("step row attach skipped", exc_info=True)
    # ⛓ ▭ CHAIN on 1W (2026-12-07, user GIS 1W "gadadebuli zonebi" → ✅): overlapping ▭ boxes ↗/→/↘ as chips on the 🧩 STRUCT row
    # (1D runs inside struct_signals.attach_bars above). backend/struct_signals.py, nightly store + live fallback. Display only.
    if tf == "1w" and result:
        try:
            from struct_signals import attach_bars as _struct_attach_w
            _struct_attach_w(result, ticker, "1w")
        except Exception:
            log.debug("struct chain 1w attach skipped", exc_info=True)
        # 〽️ EW on 1W (2026-12-11, user "gaakete orive"): the same automatic Elliott count on the weekly bars (elliott.py, 1W table)
        try:
            from elliott import attach_bars as _ew_attach_w
            _ew_attach_w(result, ticker, "1w")
        except Exception:
            log.debug("elliott 1w attach skipped", exc_info=True)
    if _warm and len(result) > bars:
        result = result[-bars:]
    return result


@app.get("/api/bar_signals/{ticker}")
def api_bar_signals_route(ticker: str, tf: str = "1d", bars: int = 150, universe: str = "sp500"):
    """HTTP route of the Superchart matrix (2026-12-10): the same JSON as api_bar_signals, kept by bar_signals_cache until
    today's date, the input files or the Massive OHLCV change. Internal callers keep calling api_bar_signals directly."""
    import bar_signals_cache
    return bar_signals_cache.serve(ticker, tf, bars, universe)


# ── Stock Stat — bulk per-bar signal CSV for entire universe ──────────────────

def run_stock_stat(tf: str = "1d", universe: str = "sp500", bars: int = 60):
    import csv, time
    from scanner import get_universe_tickers

    t0 = time.time()
    _stock_stat_state.update(
        running=True, done=0, total=0, error=None,
        output_path=None, output_size=0, tf=tf, universe=universe, elapsed=0.0
    )
    _PREUP = {"P2", "P3", "P50", "P89"}

    try:
        tickers = get_universe_tickers(universe)
        _stock_stat_state["total"] = len(tickers)

        os.makedirs("stock_stat_output", exist_ok=True)
        out_path = f"stock_stat_output/stock_stat_{universe}_{tf}.csv"

        headers = [
            "ticker", "date", "open", "high", "low", "close", "volume",
            "vol_bucket", "turbo_score",
            # ── Canonical score columns ───────────────────────────────────────
            "FINAL_BULL_SCORE",
            "ROCKET_SCORE", "CLEAN_ENTRY_SCORE", "SHAKEOUT_ABSORB_SCORE",
            "EXTRA_BULL_SCORE", "EXPERIMENTAL_SCORE", "REBOUND_SQUEEZE_SCORE",
            "HARD_BEAR_SCORE", "VOLATILITY_RISK_SCORE",
            "HAS_ELITE_MODEL", "HAS_REBOUND_MODEL", "HAS_STRONG_BULL_MODEL",
            "FINAL_REGIME", "FINAL_SCORE_BUCKET",
            # ── RTB ───────────────────────────────────────────────────────────
            "rtb_phase", "rtb_total", "rtb_transition",
            "rtb_build", "rtb_turn", "rtb_ready", "rtb_late", "rtb_bonus3",
            "dbg_context_ready", "dbg_t4_ctx", "dbg_t6_ctx", "dbg_t4t6_activation_plus",
            "dbg_launch_cluster_count", "dbg_pending_phase", "dbg_pending_phase_count",
            "Z", "T", "L", "F", "FLY", "G", "B", "Combo", "ULT", "VOL", "VABS", "WICK",
            # ── Profile playbook (all from compute_profile_playbook_for_row) ──
            "profile_playbook_version",
            "profile_name", "profile_score", "profile_category",
            "sweet_spot_active", "late_warning",
            "bear_context_last_3", "bear_context_last_5",
            "bull_confirm_now", "bear_to_bull_confirmed",
            "bear_to_bull_bars_ago", "bear_to_bull_bonus", "bear_to_bull_pairs",
            "base_profile_score_without_btb", "category_without_btb", "category_with_btb",
            "btb_category_upgrade", "btb_created_sweet_spot",
            "btb_late_clamped", "btb_sweet_spot_allowed_profile",
            # ── ULTRA Score (independent additive ranking, no lookahead) ──────
            "ultra_score", "ultra_score_band", "ultra_score_reasons",
            "ultra_score_flags", "ultra_score_raw_before_penalty",
            "ultra_score_penalty_total",
            # ── ULTRA Score v2 calibration (replay-derived) ──────────────────
            "ultra_score_band_v2", "ultra_score_priority",
            "ultra_score_regime_bonus", "ultra_score_caps_applied",
            "ultra_score_cap_reason",
            # ── Additional fields used by ULTRA Replay combo analytics. Filled
            # opportunistically — empty when bar_signals doesn't expose them
            # (e.g. pullback_evidence_tier / abr_category / tz_intel_role
            # require running TZ Intelligence + Pullback / Rare miners which
            # would make Stock Stat much slower). Replay surfaces these as
            # 'missing dependency' rather than silent zero. ──
            "rs_strong", "rs",
            "tz_bull_flip", "tz_transition_present",
            "pullback_evidence_tier", "rare_evidence_tier",
            "tz_intel_role", "abr_category",
            # ── BETA Score ───────────────────────────────────────────────────
            "beta_score", "beta_raw", "beta_setup", "beta_momentum",
            "beta_excess", "beta_zone", "beta_auto_buy",
            # Decay-memory input — max ultra_score over past 5 bars (excludes current)
            "rolling_score_max_5d",
        ]

        def _j(lst): return " ".join(str(x) for x in lst) if lst else ""

        import sys as _sys

        # Audit counters for fail-loud check
        _audit = {
            "rows_total": 0,
            "rows_with_active_signals": 0,
            "rows_with_pf_score_gt_0": 0,
            "cat_dist": {},
            "rows_bear3": 0, "rows_bear5": 0,
            "rows_bull_now": 0, "rows_btb": 0,
            "btb_bonus_sum": 0.0,
            "sig_counts": {},
            "btb_pair_counts": {},
        }

        with open(out_path, "w", newline="", encoding="utf-8") as fh:
            wr = csv.writer(fh)
            wr.writerow(headers)
            for idx, ticker in enumerate(tickers):
                try:
                    # Fetch ≥150 bars for warm-up; trim to requested window
                    effective_bars = max(bars, 150)
                    bd = api_bar_signals(ticker, tf, effective_bars)
                    if len(bd) > bars:
                        bd = bd[-bars:]
                    for b in bd:
                        tz = b.get("tz", "")
                        _audit["rows_total"] += 1
                        act = b.get("active_signals", [])
                        if act:
                            _audit["rows_with_active_signals"] += 1
                            for s in act:
                                _audit["sig_counts"][s] = _audit["sig_counts"].get(s, 0) + 1
                        pf_sc = b.get("profile_score", 0)
                        if pf_sc > 0:
                            _audit["rows_with_pf_score_gt_0"] += 1
                        cat = b.get("profile_category", "WATCH")
                        _audit["cat_dist"][cat] = _audit["cat_dist"].get(cat, 0) + 1
                        if b.get("bear_context_last_3"): _audit["rows_bear3"] += 1
                        if b.get("bear_context_last_5"): _audit["rows_bear5"] += 1
                        if b.get("bull_confirm_now"):     _audit["rows_bull_now"] += 1
                        if b.get("bear_to_bull_confirmed"):
                            _audit["rows_btb"] += 1
                            _audit["btb_bonus_sum"] += b.get("bear_to_bull_bonus", 0)
                            for p in b.get("bear_to_bull_pairs", []):
                                _audit["btb_pair_counts"][p] = _audit["btb_pair_counts"].get(p, 0) + 1
                        wr.writerow([
                            ticker,
                            b.get("date", ""),
                            round(b.get("open", 0), 4),
                            round(b.get("high", 0), 4),
                            round(b.get("low", 0), 4),
                            round(b.get("close", 0), 4),
                            round(b.get("volume", 0), 0),
                            b.get("vol_bucket", ""),
                            b.get("turbo_score", 0),
                            b.get("FINAL_BULL_SCORE", 0),
                            b.get("ROCKET_SCORE", 0),
                            b.get("CLEAN_ENTRY_SCORE", 0),
                            b.get("SHAKEOUT_ABSORB_SCORE", 0),
                            b.get("EXTRA_BULL_SCORE", 0),
                            b.get("EXPERIMENTAL_SCORE", 0),
                            b.get("REBOUND_SQUEEZE_SCORE", 0),
                            b.get("HARD_BEAR_SCORE", 0),
                            b.get("VOLATILITY_RISK_SCORE", 0),
                            b.get("HAS_ELITE_MODEL", 0),
                            b.get("HAS_REBOUND_MODEL", 0),
                            b.get("HAS_STRONG_BULL_MODEL", 0),
                            b.get("FINAL_REGIME", ""),
                            b.get("FINAL_SCORE_BUCKET", ""),
                            b.get("rtb_phase", ""),
                            b.get("rtb_total", 0),
                            b.get("rtb_transition", ""),
                            b.get("rtb_build", 0),
                            b.get("rtb_turn", 0),
                            b.get("rtb_ready", 0),
                            b.get("rtb_late", 0),
                            b.get("rtb_bonus3", 0),
                            1 if b.get("dbg_context_ready") else 0,
                            1 if b.get("dbg_t4_ctx") else 0,
                            1 if b.get("dbg_t6_ctx") else 0,
                            1 if b.get("dbg_t4t6_activation_plus") else 0,
                            b.get("dbg_launch_cluster_count", 0),
                            b.get("dbg_pending_phase", ""),
                            b.get("dbg_pending_phase_count", 0),
                            tz if tz.startswith("Z") else "",
                            tz if tz.startswith("T") else "",
                            _j(b.get("l", [])),
                            _j(b.get("f", [])),
                            _j(b.get("fly", [])),
                            _j(b.get("g", [])),
                            _j(b.get("b", [])),
                            _j([s for s in b.get("combo", []) if s not in _PREUP]),
                            _j(b.get("ultra", [])),
                            _j(b.get("vol", [])),
                            _j(b.get("vabs", [])),
                            _j(b.get("wick", [])),
                            # ── Profile playbook fields ────────────────────────
                            b.get("profile_playbook_version", ""),
                            b.get("profile_name", ""),
                            b.get("profile_score", 0),
                            b.get("profile_category", "WATCH"),
                            b.get("sweet_spot_active", 0),
                            b.get("late_warning", 0),
                            b.get("bear_context_last_3", 0),
                            b.get("bear_context_last_5", 0),
                            b.get("bull_confirm_now", 0),
                            b.get("bear_to_bull_confirmed", 0),
                            b.get("bear_to_bull_bars_ago", 0),
                            b.get("bear_to_bull_bonus", 0),
                            _j(b.get("bear_to_bull_pairs", [])),
                            b.get("base_profile_score_without_btb", 0),
                            b.get("category_without_btb", "WATCH"),
                            b.get("category_with_btb", "WATCH"),
                            b.get("btb_category_upgrade", 0),
                            b.get("btb_created_sweet_spot", 0),
                            b.get("btb_late_clamped", 0),
                            b.get("btb_sweet_spot_allowed_profile", 0),
                            # ── ULTRA Score (computed from current/past
                            # bar fields only — never reads forward returns).
                            # Adds 6 columns; missing input fields contribute 0.
                            *(lambda _r: (
                                _r["ultra_score"], _r["ultra_score_band"],
                                " ".join(_r["ultra_score_reasons"]),
                                " ".join(_r["ultra_score_flags"]),
                                _r["ultra_score_raw_before_penalty"],
                                _r["ultra_score_penalty_total"],
                                _r.get("ultra_score_band_v2", ""),
                                _r.get("ultra_score_priority", ""),
                                _r.get("ultra_score_regime_bonus", 0),
                                " ".join(_r.get("ultra_score_caps_applied", []) or []),
                                _r.get("ultra_score_cap_reason", ""),
                            ))(_compute_ultra_score(b)),
                            # ── Additional ULTRA Replay analytics fields ──
                            # rs_strong / tz_bull_flip derived from the same
                            # parser the score uses. pullback / rare / tz_intel
                            # / abr are passed through if upstream populated
                            # them, otherwise empty.
                            *(lambda _p: (
                                int(bool(_p["rs_strong"])),
                                int(bool(_p["rs"])),
                                int(bool(_p["tz_bull_flip"])),
                                int(bool(_p["tz_transition_present"])),
                                b.get("pullback_evidence_tier", "")
                                  or (b.get("pullback") or {}).get("evidence_tier", ""),
                                b.get("rare_evidence_tier", "")
                                  or (b.get("rare_reversal") or {}).get("evidence_tier", ""),
                                b.get("tz_intel_role", "")
                                  or (b.get("tz_intel") or {}).get("role", ""),
                                b.get("abr_category", "")
                                  or (b.get("abr") or {}).get("category", ""),
                            ))(_parse_ultra_signals(b)),
                            # ── BETA Score ─────────────────────────────────
                            b.get("beta_score", 0),
                            b.get("beta_raw", 0),
                            b.get("beta_setup", 0),
                            b.get("beta_momentum", 0),
                            b.get("beta_excess", 0),
                            b.get("beta_zone", ""),
                            1 if b.get("beta_auto_buy") else 0,
                            round(float(b.get("rolling_score_max_5d", 0) or 0), 1),
                        ])
                except Exception:
                    pass
                _stock_stat_state["done"] = idx + 1
                _stock_stat_state["elapsed"] = round(time.time() - t0, 1)

        # ── PROFILE_PLAYBOOK_AUDIT ────────────────────────────────────────────
        top20_sigs  = sorted(_audit["sig_counts"], key=lambda k: -_audit["sig_counts"][k])[:20]
        top20_pairs = sorted(_audit["btb_pair_counts"], key=lambda k: -_audit["btb_pair_counts"][k])[:20]
        avg_btb = (
            round(_audit["btb_bonus_sum"] / _audit["rows_btb"], 2)
            if _audit["rows_btb"] else 0
        )
        print(
            f"PROFILE_PLAYBOOK_AUDIT universe={universe} tf={tf}\n"
            f"  rows_total={_audit['rows_total']}\n"
            f"  rows_with_active_signals={_audit['rows_with_active_signals']}\n"
            f"  rows_with_pf_score_gt_0={_audit['rows_with_pf_score_gt_0']}\n"
            f"  category_distribution={_audit['cat_dist']}\n"
            f"  rows_bear_context_last_3={_audit['rows_bear3']}\n"
            f"  rows_bear_context_last_5={_audit['rows_bear5']}\n"
            f"  rows_bull_confirm_now={_audit['rows_bull_now']}\n"
            f"  rows_bear_to_bull_confirmed={_audit['rows_btb']}\n"
            f"  avg_bear_to_bull_bonus={avg_btb}\n"
            f"  top_20_extracted_signals={top20_sigs}\n"
            f"  top_20_bear_to_bull_pairs={top20_pairs}",
            file=_sys.stderr, flush=True,
        )
        # Fail-loud check
        if (_audit["rows_with_active_signals"] > 0
                and _audit["rows_with_pf_score_gt_0"] == 0):
            log.error(
                "PROFILE_PLAYBOOK_FAILURE: active signals found in %d rows "
                "but profile_score is zero for all rows. "
                "Check extraction/scoring integration.",
                _audit["rows_with_active_signals"],
            )

        # Config snapshot
        try:
            import json as _json
            from profile_playbook import get_playbook_config_snapshot
            snap_path = "stock_stat_output/profile_playbook_config_snapshot.json"
            with open(snap_path, "w", encoding="utf-8") as _sf:
                _json.dump(get_playbook_config_snapshot(), _sf, indent=2)
        except Exception as _snap_err:
            log.warning("Config snapshot failed: %s", _snap_err)

        fsize = os.path.getsize(out_path)
        _stock_stat_state.update(
            running=False, output_path=out_path,
            output_size=fsize, elapsed=round(time.time() - t0, 1),
            scoring_engine=SCORING_ENGINE_NAME,
            scoring_version=SCORING_ENGINE_VERSION,
            bars_used=bars,
        )
        try:
            from chart_obs_api_v2 import import_stock_stat_csv
            result = import_stock_stat_csv(out_path)
            log.info("Auto-imported stock_stat into DB: %s", result)
        except Exception as _imp_err:
            log.warning("stock_stat DB auto-import failed: %s", _imp_err)
    except Exception as e:
        _stock_stat_state.update(
            running=False, error=str(e),
            elapsed=round(time.time() - t0, 1)
        )


@app.post("/api/stock-stat/trigger")
def api_stock_stat_trigger(
    background_tasks: BackgroundTasks,
    tf: str = "1d", universe: str = "sp500", bars: int = 60,
):
    if _stock_stat_state["running"]:
        raise HTTPException(400, "Stock Stat scan already running")
    background_tasks.add_task(run_stock_stat, tf, universe, bars)
    return {"ok": True}


@app.get("/api/stock-stat/status")
def api_stock_stat_status():
    return _stock_stat_state


@app.get("/api/stock-stat/download")
def api_stock_stat_download():
    path = _stock_stat_state.get("output_path")
    if not path or not os.path.exists(path):
        raise HTTPException(404, "No output file — run a scan first")
    return FileResponse(path, media_type="text/csv", filename=os.path.basename(path))


# ── Sector Analysis ────────────────────────────────────────────────────────────
from sector_engine import (
    get_sector_overview,
    get_sector_detail,
    get_sector_rrg,
    get_sector_heatmap,
    get_macro_matrix,
)


def _sector_err(exc: Exception) -> dict:
    """Stable error envelope so sector endpoints never return raw 500 text."""
    return {
        "ok": False,
        "last_updated": round(__import__("time").time()),
        "data": None,
        "errors": [str(exc)],
    }


# Primary routes — /api/sectors/ (plural)
@app.get("/api/sectors/overview")
def api_sectors_overview():
    try:
        return get_sector_overview()
    except Exception as exc:
        return _sector_err(exc)


@app.get("/api/sectors/rrg")
def api_sectors_rrg(trail: int = 12):
    try:
        return get_sector_rrg(trail=trail)
    except Exception as exc:
        return _sector_err(exc)


@app.get("/api/sectors/heatmap")
def api_sectors_heatmap(metric: str = "return_1d"):
    try:
        return get_sector_heatmap(metric)
    except Exception as exc:
        return _sector_err(exc)


@app.get("/api/sectors/macro")
def api_sectors_macro():
    try:
        return get_macro_matrix()
    except Exception as exc:
        return _sector_err(exc)


# Must be registered AFTER the fixed-path routes above to avoid shadowing them
@app.get("/api/sectors/{etf}")
def api_sectors_detail(etf: str):
    try:
        return get_sector_detail(etf)
    except Exception as exc:
        return _sector_err(exc)


# Backward-compatible aliases — /api/sector/ (singular, kept for any existing callers)
@app.get("/api/sector/overview")
def api_sector_overview_alias():
    return api_sectors_overview()


@app.get("/api/sector/rrg")
def api_sector_rrg_alias(trail: int = 12):
    return api_sectors_rrg(trail=trail)


@app.get("/api/sector/heatmap")
def api_sector_heatmap_alias(metric: str = "return_1d"):
    return api_sectors_heatmap(metric=metric)


@app.get("/api/sector/detail/{ticker}")
def api_sector_detail_alias(ticker: str):
    return api_sectors_detail(ticker)


# ── Replay Analytics ──────────────────────────────────────────────────────────
import replay_engine as _re
import csv as _csv
import io as _io
from fastapi.responses import Response as _Response


@app.post("/api/replay/run")
def api_replay_run(background_tasks: BackgroundTasks, tf: str = "1d", universe: str = "sp500"):
    state = _re.get_state()
    if state.get("status") == "running":
        raise HTTPException(400, "Replay already running")
    background_tasks.add_task(_re.run_replay, tf, universe)
    return {"status": "started"}


@app.get("/api/replay/status")
def api_replay_status():
    return _re.get_state()


@app.get("/api/replay/reports")
def api_replay_reports():
    return {"reports": _re.get_report_list()}


@app.get("/api/replay/report/{name}")
def api_replay_report(name: str, page: int = 1, page_size: int = 500):
    data, err = _re.load_report(name, page, page_size)
    if err:
        raise HTTPException(404, err)
    return data


@app.get("/api/replay/export/{name}")
def api_replay_export(name: str):
    data, err = _re.load_report(name, 1, 999999)
    if err:
        raise HTTPException(404, err)
    rows = data.get("rows", [])
    if not rows:
        raise HTTPException(404, "No data for section")
    buf = _io.StringIO()
    w = _csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
    w.writeheader()
    w.writerows(rows)
    return _Response(
        buf.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="replay_{name}.csv"'},
    )


@app.get("/api/replay/export-all")
def api_replay_export_all():
    data = _re.export_zip()
    return _Response(
        data,
        media_type="application/zip",
        headers={"Content-Disposition": 'attachment; filename="replay_analytics.zip"'},
    )


# ── TZ/WLNBB Analyzer endpoints ──────────────────────────────────────────────

def _filter_nasdaq_batch(tickers: list, batch: str) -> list:
    """Filter NASDAQ tickers by alphabetical batch.
    batch='a_m' -> first letter A-M  (nasdaq)
    batch='n_z' -> first letter N-Z  (nasdaq)
    batch='a_f' -> first letter A-F  (nasdaq_gt5)
    batch='g_m' -> first letter G-M  (nasdaq_gt5)
    batch='n_s' -> first letter N-S  (nasdaq_gt5)
    batch='t_z' -> first letter T-Z  (nasdaq_gt5)
    batch='other' -> first letter non-alpha
    batch='' or 'all' -> no filter
    """
    if not batch or batch == "all":
        return tickers
    _RANGES = {
        "a_m": ("A", "M"), "n_z": ("N", "Z"),
        "a_f": ("A", "F"), "g_m": ("G", "M"),
        "n_s": ("N", "S"), "t_z": ("T", "Z"),
    }
    if batch in _RANGES:
        lo, hi = _RANGES[batch]
        return [t for t in tickers if t and t[0].upper().isalpha() and lo <= t[0].upper() <= hi]
    if batch == "other":
        return [t for t in tickers if not (t and t[0].upper().isalpha())]
    return tickers


def _tz_batch_stat_path(universe: str, tf: str, nasdaq_batch: str = "") -> str:
    """Return the canonical stock_stat CSV path for a given universe/tf/batch."""
    if nasdaq_batch and nasdaq_batch != "all":
        if universe == "nasdaq":
            return f"stock_stat_tz_wlnbb_nasdaq_{nasdaq_batch}_{tf}.csv"
        if universe == "nasdaq_gt5":
            return f"stock_stat_tz_wlnbb_nasdaq_gt5_{nasdaq_batch}_{tf}.csv"
    return f"stock_stat_tz_wlnbb_{universe}_{tf}.csv"


def _tz_batch_replay_path(universe: str, tf: str, nasdaq_batch: str = "") -> str:
    """Return the canonical replay ZIP path for a given universe/tf/batch."""
    if nasdaq_batch and nasdaq_batch != "all":
        if universe == "nasdaq":
            return f"replay_tz_wlnbb_nasdaq_{nasdaq_batch}_{tf}_analytics.zip"
        if universe == "nasdaq_gt5":
            return f"replay_tz_wlnbb_nasdaq_gt5_{nasdaq_batch}_{tf}_analytics.zip"
    return f"replay_tz_wlnbb_{universe}_{tf}_analytics.zip"


_tz_wlnbb_state: dict = {"running": False, "done": 0, "total": 0, "output": None, "error": None}


@app.get("/api/tz-wlnbb/scan")
def api_tz_wlnbb_scan(
    universe: str = "sp500",
    tf: str = "1d",
    min_price: float = 0,
    max_price: float = 1e9,
    min_volume: float = 0,
    signal_type: str = "all",
    signal_name: str = "",
    recent_window: int = 1,
    nasdaq_batch: str = "",
):
    """Return latest TZ/WLNBB signals from stock_stat CSV."""
    try:
        import csv as _csv
        stat_path = _tz_batch_stat_path(universe, tf, nasdaq_batch)
        if not os.path.exists(stat_path):
            # fallback to generic universe path
            stat_path = f"stock_stat_tz_wlnbb_{universe}_{tf}.csv"
        if not os.path.exists(stat_path):
            # last-resort fallback to old naming
            stat_path = f"stock_stat_tz_wlnbb_{tf}.csv"
        if not os.path.exists(stat_path):
            return {"results": [], "error": "No stock_stat_tz_wlnbb CSV found. Run generate-stock-stat first."}

        rows_by_ticker: dict = {}
        with open(stat_path, newline="", encoding="utf-8") as f:
            reader = _csv.DictReader(f)
            for row in reader:
                if row.get("universe", "") != universe:
                    continue
                t = row.get("ticker", "")
                rows_by_ticker.setdefault(t, []).append(row)

        results = []
        for ticker, rows in rows_by_ticker.items():
            rows.sort(key=lambda x: x.get("date", ""))
            recent = rows[-recent_window:]
            for row in recent:
                try:
                    price = float(row.get("close", 0) or 0)
                    vol   = float(row.get("volume", 0) or 0)
                    if price < min_price or price > max_price:
                        continue
                    if min_volume > 0 and vol < min_volume:
                        continue
                    if signal_type not in ("all", ""):
                        has_sig = False
                        if signal_type == "T"     and row.get("t_signal"):          has_sig = True
                        if signal_type == "Z"     and row.get("z_signal"):          has_sig = True
                        if signal_type == "L"     and row.get("l_signal"):          has_sig = True
                        if signal_type == "PREUP" and row.get("preup_signal"):      has_sig = True
                        if signal_type == "PREDN" and row.get("predn_signal"):      has_sig = True
                        if signal_type == "Combo" and row.get("has_tz_l_combo") == "1": has_sig = True
                        if not has_sig:
                            continue
                    if signal_name:
                        if signal_name not in [
                            row.get("t_signal", ""), row.get("z_signal", ""),
                            row.get("l_signal", ""), row.get("preup_signal", ""),
                            row.get("predn_signal", ""),
                        ]:
                            continue
                    results.append(row)
                except Exception:
                    pass

        results.sort(key=lambda x: x.get("date", ""), reverse=True)
        return {"results": results[:2000]}
    except Exception as exc:
        log.exception("tz-wlnbb scan error")
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/tz-wlnbb/stats/suffix")
def api_tz_wlnbb_stats_suffix(
    universe: str = "sp500",
    tf: str = "1d",
    nasdaq_batch: str = "",
    signal_type: str = "all",     # all | T | Z | L | PREUP | PREDN
    base_signal: str = "",         # optional exact base (e.g. "T4", "Z6", "L34", "P55")
    min_count: int = 5,            # drop slices with fewer than N rows
    return_horizon: str = "5d",    # 1d | 3d | 5d | 10d  (drives win/avg/median)
):
    """Suffix-breakdown statistics for TZ/WLNBB signals.

    Aggregates each (base_signal, ne_suffix, wick_suffix, penetration_suffix)
    combination across the saved stock_stat CSV and returns count, win rate,
    avg / median forward return, and the marginal vs the base. The exact
    suffix vocabulary mirrors the Pine script:
        ne_suffix:          E (new-extreme close) | N (none)
        wick_suffix:        U (wick up) | D (wick down) | B (both) | "" (none)
        penetration_suffix: H (both) | P (upper) | R (lower) | "" (none)
    """
    import csv as _csv
    import statistics as _stat

    horizon_col = {
        "1d":  "ret_1d",
        "3d":  "ret_3d",
        "5d":  "ret_5d",
        "10d": "ret_10d",
    }.get(return_horizon, "ret_5d")

    stat_path = _tz_batch_stat_path(universe, tf, nasdaq_batch)
    if not os.path.exists(stat_path):
        stat_path = f"stock_stat_tz_wlnbb_{universe}_{tf}.csv"
    if not os.path.exists(stat_path):
        stat_path = f"stock_stat_tz_wlnbb_{tf}.csv"
    if not os.path.exists(stat_path):
        return {"slices": [], "base_totals": [], "error":
                "No stock_stat_tz_wlnbb CSV found. Run generate-stock-stat first."}

    # Map signal_type → list of base-signal column names to pull from
    type_cols = {
        "T":     ["t_signal"],
        "Z":     ["z_signal"],
        "L":     ["l_signal"],
        "PREUP": ["preup_signal"],
        "PREDN": ["predn_signal"],
    }
    if signal_type in type_cols:
        cols_to_scan = type_cols[signal_type]
    else:
        cols_to_scan = ["t_signal", "z_signal", "l_signal", "preup_signal", "predn_signal"]

    # slices[(base, vol_bkt, ne, wick, pen, cls_eff)] = list[float] of returns
    slices: dict[tuple, list[float]] = {}
    base_totals: dict[str, list[float]] = {}

    with open(stat_path, newline="", encoding="utf-8") as f:
        reader = _csv.DictReader(f)
        for row in reader:
            if row.get("universe", "") != universe:
                continue
            ret_raw = row.get(horizon_col, "")
            if ret_raw in ("", None):
                continue
            try:
                ret = float(ret_raw)
            except (TypeError, ValueError):
                continue
            vol_bkt = (row.get("volume_bucket") or "").strip()
            ne   = (row.get("ne_suffix")          or "").strip()
            wick = (row.get("wick_suffix")        or "").strip()
            pen  = (row.get("penetration_suffix") or "").strip()
            cls_ = (row.get("close_suffix")       or "").strip()
            try:
                cls_appended = int(row.get("close_appended") or 0) == 1
            except (TypeError, ValueError):
                cls_appended = False
            # Use the close suffix only when the bar actually appends it; otherwise
            # collapse to empty so the slice keys mirror the visible label.
            cls_eff = cls_ if cls_appended else ""
            for col in cols_to_scan:
                base = (row.get(col) or "").strip()
                if not base:
                    continue
                if base_signal and base != base_signal:
                    continue
                slices.setdefault((base, vol_bkt, ne, wick, pen, cls_eff), []).append(ret)
                base_totals.setdefault(base, []).append(ret)

    def _summarize(returns: list[float]) -> dict:
        n = len(returns)
        if not n:
            return {"count": 0, "win_rate": 0.0, "avg_ret": 0.0,
                    "median_ret": 0.0, "p25_ret": 0.0, "p75_ret": 0.0}
        wins = sum(1 for r in returns if r > 0)
        s = sorted(returns)
        return {
            "count":      n,
            "win_rate":   round(wins / n * 100, 2),
            "avg_ret":    round(sum(returns) / n, 3),
            "median_ret": round(_stat.median(returns), 3),
            "p25_ret":    round(s[max(0, n // 4 - 1)],          3),
            "p75_ret":    round(s[min(n - 1, (3 * n) // 4)],    3),
        }

    base_summary = {b: _summarize(rets) for b, rets in base_totals.items()}

    slices_out: list[dict] = []
    for (base, vol_bkt, ne, wick, pen, cls_), rets in slices.items():
        if len(rets) < min_count:
            continue
        s = _summarize(rets)
        bs = base_summary.get(base) or {}
        s["base_signal"]         = base
        s["volume_bucket"]       = vol_bkt
        s["ne_suffix"]           = ne
        s["wick_suffix"]         = wick
        s["penetration_suffix"]  = pen
        s["close_suffix"]        = cls_
        s["suffix_label"]        = (ne + wick + pen + cls_) or "—"
        s["base_count"]          = bs.get("count", 0)
        s["base_win_rate"]       = bs.get("win_rate", 0.0)
        s["base_avg_ret"]        = bs.get("avg_ret", 0.0)
        s["win_rate_lift"]       = round(s["win_rate"] - bs.get("win_rate", 0.0), 2)
        s["avg_ret_lift"]        = round(s["avg_ret"]  - bs.get("avg_ret",  0.0), 3)
        slices_out.append(s)

    slices_out.sort(key=lambda r: (-r["count"], -r["avg_ret"]))

    base_totals_out = [
        {"base_signal": b, **_summarize(rets)}
        for b, rets in base_totals.items()
        if len(rets) >= min_count
    ]
    base_totals_out.sort(key=lambda r: (-r["count"], -r["avg_ret"]))

    return {
        "universe": universe, "tf": tf, "horizon": return_horizon,
        "stat_path": stat_path,
        "signal_type": signal_type, "base_signal": base_signal or None,
        "min_count": min_count,
        "slices":      slices_out,
        "base_totals": base_totals_out,
    }


def _tz_resolve_stat_path(universe: str, tf: str, nasdaq_batch: str) -> str | None:
    """Return the first existing stock_stat_tz_wlnbb CSV path, or None."""
    p = _tz_batch_stat_path(universe, tf, nasdaq_batch)
    if os.path.exists(p): return p
    p = f"stock_stat_tz_wlnbb_{universe}_{tf}.csv"
    if os.path.exists(p): return p
    p = f"stock_stat_tz_wlnbb_{tf}.csv"
    if os.path.exists(p): return p
    return None


def _tz_iter_rows(stat_path: str, universe: str):
    """Yield CSV rows filtered to the requested universe."""
    import csv as _csv
    with open(stat_path, newline="", encoding="utf-8") as f:
        for row in _csv.DictReader(f):
            if row.get("universe", "") == universe:
                yield row


def _tz_summary(returns: list[float]) -> dict:
    import statistics as _stat
    n = len(returns)
    if not n:
        return {"count": 0, "win_rate": 0.0, "avg_ret": 0.0,
                "median_ret": 0.0, "p25_ret": 0.0, "p75_ret": 0.0}
    wins = sum(1 for r in returns if r > 0)
    s = sorted(returns)
    return {
        "count":      n,
        "win_rate":   round(wins / n * 100, 2),
        "avg_ret":    round(sum(returns) / n, 3),
        "median_ret": round(_stat.median(returns), 3),
        "p25_ret":    round(s[max(0, n // 4 - 1)],          3),
        "p75_ret":    round(s[min(n - 1, (3 * n) // 4)],    3),
    }


_TZ_SIG_COLS = {
    "T":     ["t_signal"],
    "Z":     ["z_signal"],
    "L":     ["l_signal"],
    "PREUP": ["preup_signal"],
    "PREDN": ["predn_signal"],
}
_TZ_ALL_COLS = ["t_signal", "z_signal", "l_signal", "preup_signal", "predn_signal"]


@app.get("/api/tz-wlnbb/stats/leaderboard")
def api_tz_wlnbb_stats_leaderboard(
    universe: str = "sp500",
    tf: str = "1d",
    nasdaq_batch: str = "",
    signal_type: str = "all",
    min_count: int = 5,
):
    """Per-signal performance leaderboard across 1d/3d/5d/10d horizons.

    Returns count plus win-rate / avg / median return at each horizon, plus the
    clean_win_5d / big_win_10d / fail_5d / fail_10d outcome rates that
    stock_stat already labels.
    """
    stat_path = _tz_resolve_stat_path(universe, tf, nasdaq_batch)
    if not stat_path:
        return {"rows": [], "error": "No stock_stat_tz_wlnbb CSV found. Run generate-stock-stat first."}

    cols_to_scan = _TZ_SIG_COLS.get(signal_type, _TZ_ALL_COLS)

    # bucket[signal] = {h: list[float], outcomes: {key: list[int]}}
    horizons = ("ret_1d", "ret_3d", "ret_5d", "ret_10d")
    outcomes = ("clean_win_5d", "big_win_10d", "fail_5d", "fail_10d")

    by_sig: dict[str, dict] = {}

    for row in _tz_iter_rows(stat_path, universe):
        signals_in_row: list[str] = []
        for col in cols_to_scan:
            v = (row.get(col) or "").strip()
            if v:
                signals_in_row.append(v)
        if not signals_in_row:
            continue
        # Deduplicate so a row that fires both T-and-L doesn't double-count one signal
        for sig in set(signals_in_row):
            slot = by_sig.setdefault(sig, {
                "ret_1d": [], "ret_3d": [], "ret_5d": [], "ret_10d": [],
                "clean_win_5d": 0, "big_win_10d": 0, "fail_5d": 0, "fail_10d": 0,
                "count": 0,
            })
            slot["count"] += 1
            for h in horizons:
                raw = row.get(h, "")
                if raw in ("", None): continue
                try:
                    slot[h].append(float(raw))
                except (TypeError, ValueError):
                    pass
            for ok in outcomes:
                if (row.get(ok) or "").strip() == "1":
                    slot[ok] += 1

    out_rows: list[dict] = []
    for sig, slot in by_sig.items():
        if slot["count"] < min_count:
            continue
        rec = {"signal": sig, "count": slot["count"]}
        for h in horizons:
            s = _tz_summary(slot[h])
            rec[f"{h}_win_rate"]   = s["win_rate"]
            rec[f"{h}_avg_ret"]    = s["avg_ret"]
            rec[f"{h}_median_ret"] = s["median_ret"]
        n = slot["count"]
        rec["clean_win_5d_pct"] = round(slot["clean_win_5d"] / n * 100, 2)
        rec["big_win_10d_pct"]  = round(slot["big_win_10d"]  / n * 100, 2)
        rec["fail_5d_pct"]      = round(slot["fail_5d"]      / n * 100, 2)
        rec["fail_10d_pct"]     = round(slot["fail_10d"]     / n * 100, 2)
        # Family tag for color coding on the UI
        if sig.startswith("T"):   fam = "T"
        elif sig.startswith("Z"): fam = "Z"
        elif sig.startswith("L"): fam = "L"
        elif sig.startswith("P"): fam = "PREUP"
        elif sig.startswith("D"): fam = "PREDN"
        else:                     fam = "OTHER"
        rec["family"] = fam
        out_rows.append(rec)
    out_rows.sort(key=lambda r: (-(r["count"]), -(r["ret_5d_avg_ret"] or 0)))

    return {"rows": out_rows, "stat_path": stat_path,
            "universe": universe, "tf": tf, "signal_type": signal_type,
            "min_count": min_count}


@app.get("/api/tz-wlnbb/stats/bucket-matrix")
def api_tz_wlnbb_stats_bucket_matrix(
    universe: str = "sp500",
    tf: str = "1d",
    nasdaq_batch: str = "",
    signal_type: str = "all",
    return_horizon: str = "5d",
    min_count: int = 3,
):
    """Crosstab of volume_bucket (W/L/N/B/VB) × signal_name.

    Each cell shows count + win-rate + avg forward return at the chosen
    horizon, so you can see e.g. whether T4 fires better on VB or W bars.
    """
    horizon_col = {"1d": "ret_1d", "3d": "ret_3d", "5d": "ret_5d", "10d": "ret_10d"}.get(return_horizon, "ret_5d")

    stat_path = _tz_resolve_stat_path(universe, tf, nasdaq_batch)
    if not stat_path:
        return {"cells": [], "error": "No stock_stat_tz_wlnbb CSV found. Run generate-stock-stat first."}

    cols_to_scan = _TZ_SIG_COLS.get(signal_type, _TZ_ALL_COLS)
    buckets_order = ["W", "L", "N", "B", "VB"]

    # cell[(sig, bucket)] = list[float]
    cells: dict[tuple, list[float]] = {}
    sig_totals: dict[str, list[float]] = {}
    bucket_totals: dict[str, list[float]] = {}

    for row in _tz_iter_rows(stat_path, universe):
        bkt = (row.get("volume_bucket") or "").strip()
        if bkt not in buckets_order:
            continue
        raw = row.get(horizon_col, "")
        if raw in ("", None): continue
        try:
            ret = float(raw)
        except (TypeError, ValueError):
            continue
        signals_in_row = {(row.get(c) or "").strip() for c in cols_to_scan if (row.get(c) or "").strip()}
        for sig in signals_in_row:
            cells.setdefault((sig, bkt), []).append(ret)
            sig_totals.setdefault(sig, []).append(ret)
            bucket_totals.setdefault(bkt, []).append(ret)

    cells_out: list[dict] = []
    for (sig, bkt), rets in cells.items():
        if len(rets) < min_count:
            continue
        s = _tz_summary(rets)
        s["signal"] = sig
        s["volume_bucket"] = bkt
        cells_out.append(s)

    sig_totals_out = [{"signal": s, **_tz_summary(r)} for s, r in sig_totals.items() if len(r) >= min_count]
    bucket_totals_out = [{"volume_bucket": b, **_tz_summary(r)} for b, r in bucket_totals.items() if len(r) >= min_count]

    sig_totals_out.sort(key=lambda r: (-r["count"], -r["avg_ret"]))
    bucket_totals_out.sort(key=lambda r: buckets_order.index(r["volume_bucket"]) if r["volume_bucket"] in buckets_order else 99)
    cells_out.sort(key=lambda r: (r["signal"], buckets_order.index(r["volume_bucket"]) if r["volume_bucket"] in buckets_order else 99))

    return {
        "horizon": return_horizon, "stat_path": stat_path,
        "universe": universe, "tf": tf, "signal_type": signal_type,
        "min_count": min_count, "buckets": buckets_order,
        "cells": cells_out, "signal_totals": sig_totals_out,
        "bucket_totals": bucket_totals_out,
    }


@app.get("/api/tz-wlnbb/stats/sequence")
def api_tz_wlnbb_stats_sequence(
    universe: str = "sp500",
    tf: str = "1d",
    nasdaq_batch: str = "",
    signal_type: str = "all",
    return_horizon: str = "5d",
    prev_window: int = 1,          # 1 | 3 | 5  (uses prev_N_signal_summary)
    min_count: int = 5,
):
    """Co-occurrence statistics: for each (prev_signal → current_signal) pair
    in the saved stock_stat, return count, win rate, avg forward return at
    the chosen horizon. Uses prev_{1|3|5}_signal_summary already produced
    by the stock_stat generator.
    """
    horizon_col = {"1d": "ret_1d", "3d": "ret_3d", "5d": "ret_5d", "10d": "ret_10d"}.get(return_horizon, "ret_5d")
    prev_col = {1: "prev_1_signal_summary", 3: "prev_3_signal_summary", 5: "prev_5_signal_summary"}.get(prev_window, "prev_1_signal_summary")

    stat_path = _tz_resolve_stat_path(universe, tf, nasdaq_batch)
    if not stat_path:
        return {"pairs": [], "error": "No stock_stat_tz_wlnbb CSV found. Run generate-stock-stat first."}

    cols_to_scan = _TZ_SIG_COLS.get(signal_type, _TZ_ALL_COLS)

    # pair[(prev, curr)] = list[float]
    pair_rets: dict[tuple, list[float]] = {}
    curr_totals: dict[str, list[float]] = {}

    for row in _tz_iter_rows(stat_path, universe):
        raw = row.get(horizon_col, "")
        if raw in ("", None): continue
        try: ret = float(raw)
        except (TypeError, ValueError): continue
        curr_signals = [(row.get(c) or "").strip() for c in cols_to_scan]
        curr_signals = [c for c in curr_signals if c]
        if not curr_signals: continue
        prev_raw = (row.get(prev_col) or "").strip()
        if not prev_raw: continue
        prev_tokens = [p for p in prev_raw.split("|") if p]
        if not prev_tokens: continue
        for cur in set(curr_signals):
            curr_totals.setdefault(cur, []).append(ret)
            for pr in set(prev_tokens):
                pair_rets.setdefault((pr, cur), []).append(ret)

    curr_baseline = {c: _tz_summary(r) for c, r in curr_totals.items()}

    out: list[dict] = []
    for (prev, cur), rets in pair_rets.items():
        if len(rets) < min_count: continue
        s = _tz_summary(rets)
        s["prev_signal"] = prev
        s["current_signal"] = cur
        base = curr_baseline.get(cur) or {}
        s["base_count"]    = base.get("count", 0)
        s["base_win_rate"] = base.get("win_rate", 0.0)
        s["base_avg_ret"]  = base.get("avg_ret", 0.0)
        s["win_rate_lift"] = round(s["win_rate"] - base.get("win_rate", 0.0), 2)
        s["avg_ret_lift"]  = round(s["avg_ret"]  - base.get("avg_ret",  0.0), 3)
        out.append(s)
    out.sort(key=lambda r: (-r["count"], -r["avg_ret"]))

    base_rows = [{"current_signal": c, **v} for c, v in curr_baseline.items() if v.get("count", 0) >= min_count]
    base_rows.sort(key=lambda r: (-r["count"], -r["avg_ret"]))

    return {
        "horizon": return_horizon, "prev_window": prev_window,
        "stat_path": stat_path, "universe": universe, "tf": tf,
        "signal_type": signal_type, "min_count": min_count,
        "pairs": out, "current_baseline": base_rows,
    }


@app.post("/api/tz-wlnbb/build-whitelists")
def api_tz_wlnbb_build_whitelists(
    universe: str = "sp500",
    tf: str = "1d",
    nasdaq_batch: str = "",
    output_dir: str = ".",
):
    """Generate composite/seq4/composite_seq4 whitelist+blacklist CSVs from stock_stat.

    Reads the existing stock_stat_tz_wlnbb CSV and writes 7 CSV files to output_dir.
    Returns summary counts. Run generate-stock-stat first to create the source data.
    """
    from tz_intelligence.whitelist_builder import build_whitelists

    stat_path = _tz_resolve_stat_path(universe, tf, nasdaq_batch)
    if not stat_path:
        return {"error": "No stock_stat_tz_wlnbb CSV found. Run generate-stock-stat first."}

    # Prevent path traversal
    abs_out = os.path.realpath(output_dir)
    if not abs_out.startswith(os.path.realpath(".")):
        return {"error": "output_dir must be within the working directory"}

    os.makedirs(abs_out, exist_ok=True)
    result = build_whitelists(stat_path, abs_out)
    return {"stat_path": stat_path, "output_dir": abs_out, **result}


@app.post("/api/tz-wlnbb/generate-stock-stat")
def api_tz_wlnbb_generate(
    background_tasks: BackgroundTasks,
    universe: str = "sp500",
    tf: str = "1d",
    bars: int = 500,
    nasdaq_batch: str = "",
    mode: str = "full",       # 260523 v4.9 Phase 2: "full" | "today"
):
    """Trigger stock_stat regeneration.

    mode='full'   → rewrite the entire CSV from scratch (old behaviour, default).
    mode='today'  → incremental: read existing CSV, fetch only NEW bars per
                    ticker since last date, append them. ~100× faster on daily
                    refresh once the universe is already populated.
    """
    global _tz_wlnbb_state
    if _tz_wlnbb_state.get("running"):
        raise HTTPException(status_code=409, detail="Already running")
    if universe == "nasdaq" and not nasdaq_batch:
        nasdaq_batch = "a_m"  # safe default; full NASDAQ at once is too large
    if universe == "nasdaq" and nasdaq_batch == "all":
        raise HTTPException(
            status_code=400,
            detail="nasdaq_batch='all' is not allowed — NASDAQ is too large for a single run. "
                   "Use 'a_m' then 'n_z' separately.",
        )
    if mode not in ("full", "today"):
        raise HTTPException(status_code=400, detail=f"mode must be 'full' or 'today', got '{mode}'")
    background_tasks.add_task(_run_tz_wlnbb_stock_stat, universe, tf, bars, nasdaq_batch, mode)
    return {"status": "started", "mode": mode, "nasdaq_batch": nasdaq_batch or None}


@app.post("/api/tz-wlnbb/stop")
def api_tz_wlnbb_stop():
    """Signal a running generate-stock-stat to stop after the current ticker."""
    _tz_wlnbb_state["stop_requested"] = True
    return {"ok": True, "message": "Stop requested"}


def _run_tz_wlnbb_stock_stat(universe: str, tf: str, bars: int, nasdaq_batch: str = "", mode: str = "full"):
    global _tz_wlnbb_state
    _tz_wlnbb_state = {
        "running": True, "done": 0, "total": 0, "output": None, "error": None,
        "stop_requested": False, "nasdaq_batch": nasdaq_batch or None,
        "mode": mode,
    }
    try:
        from analyzers.tz_wlnbb.stock_stat import generate_stock_stat, generate_stock_stat_incremental
        from scanner import get_universe_tickers

        # nasdaq_gt5 loads NASDAQ tickers and enforces close >= 5 during generation
        source_universe = "nasdaq" if universe == "nasdaq_gt5" else universe
        gen_min_price   = 5.0     if universe == "nasdaq_gt5" else 0.0

        if universe == "split":
            # Force-refresh the split service so we get the latest window,
            # write split_universe_latest.csv as the canonical reference, and
            # use exactly those tickers — no stale cache.
            from split_universe import split_service as _svc
            fresh = _svc.get_split_universe_result(force_refresh=True)
            tickers = list(fresh.tickers)
            log.info(
                "split universe: force-refreshed %d tickers "
                "(total_events=%d reverse=%d stock_like=%d filtered_non_stock=%d) "
                "for stock_stat generation",
                len(tickers), fresh.total_events, fresh.reverse_split_events,
                fresh.stock_like_events, fresh.filtered_non_stock,
            )
        else:
            try:
                tickers = get_universe_tickers(source_universe)
            except Exception:
                try:
                    from scanner import get_tickers
                    tickers = get_tickers() or []
                except Exception:
                    tickers = []

        if universe in ("nasdaq", "nasdaq_gt5") and nasdaq_batch and nasdaq_batch != "all":
            tickers = _filter_nasdaq_batch(tickers, nasdaq_batch)
            log.info("%s batch=%s: %d tickers after filter", universe, nasdaq_batch, len(tickers))
        if universe == "nasdaq_gt5":
            log.info("nasdaq_gt5: %d tickers loaded; price >= 5 filter will apply", len(tickers))

        _tz_wlnbb_state["total"] = len(tickers)

        # Phase 0: Massive primary, yfinance only if ALLOW_YFINANCE_FALLBACK=1
        from data_polygon import fetch_bars as _fetch_bars, polygon_available
        if polygon_available():
            def _fetch(ticker, interval, n_bars_or_kw=None, since=None):
                # Two call conventions supported:
                #  (ticker, interval, n_bars)         — full scan path
                #  (ticker, interval, since="YYYY-MM-DD") — incremental path
                if since is not None:
                    from datetime import date as _date, datetime as _dt
                    try:
                        s = _dt.strptime(since[:10], "%Y-%m-%d").date()
                    except Exception:
                        s = _date.today()
                    days = max((_date.today() - s).days + 5, 5)
                    return _fetch_bars(ticker, interval=interval, days=days)
                # Default full-history path: bars → days w/ safety margin
                n_bars = n_bars_or_kw if isinstance(n_bars_or_kw, int) else 500
                days = max(int(n_bars * 1.6), 365)
                return _fetch_bars(ticker, interval=interval, days=days)
        else:
            from data import fetch_ohlcv as _fetch_yf
            def _fetch(ticker, interval, n_bars_or_kw=None, since=None):
                if since is not None:
                    return _fetch_yf(ticker, interval, bars=500, since=since)
                n_bars = n_bars_or_kw if isinstance(n_bars_or_kw, int) else 500
                return _fetch_yf(ticker, interval, n_bars)

        def _on_progress(done, total):
            _tz_wlnbb_state["done"] = done
            _tz_wlnbb_state["total"] = total

        def _should_stop():
            return bool(_tz_wlnbb_state.get("stop_requested"))

        out_path = _tz_batch_stat_path(universe, tf, nasdaq_batch)
        if mode == "today":
            path, audit = generate_stock_stat_incremental(
                tickers, _fetch, universe=universe, tf=tf,
                output_path=out_path,
                progress_callback=_on_progress,
                early_stop_fn=_should_stop,
            )
        else:
            path, audit = generate_stock_stat(
                tickers, _fetch, universe=universe, tf=tf, bars=bars,
                min_price=gen_min_price,
                output_path=out_path,
                progress_callback=_on_progress,
                early_stop_fn=_should_stop,
            )
        _tz_wlnbb_state["output"] = path
        _tz_wlnbb_state["audit"] = audit

        # Record scan_state for the admin / future incremental decisions
        try:
            from scan_state import set_last_scan
            from datetime import date as _date
            today_str = _date.today().strftime("%Y-%m-%d")
            set_last_scan(universe, tf, today_str,
                          mode=mode, nasdaq_batch=nasdaq_batch,
                          notes=f"rows_added={audit.get('rows_added', audit.get('rows_processed', 0))}")
        except Exception as _exc:
            log.warning("scan_state.set_last_scan skipped: %s", _exc)
    except Exception as exc:
        log.exception("tz_wlnbb stock_stat generation failed")
        _tz_wlnbb_state["error"] = str(exc)
    finally:
        _tz_wlnbb_state["running"] = False


@app.get("/api/tz-wlnbb/status")
def api_tz_wlnbb_status():
    return _tz_wlnbb_state


@app.get("/api/tz-wlnbb/replay-perf")
def api_tz_wlnbb_replay_perf(
    kind: str = "body_wick",
    universe: str = "sp500",
    tf: str = "1d",
    min_count: int = 30,
    sort: str = "top",
    limit: int = 200,
):
    """Compute body_wick or gap_range performance from the latest stock_stat CSV.

    kind   : "body_wick" or "gap_range"
    sort   : "top" (avg_ret_10d desc, fail<20), "bad" (avg_ret_10d asc <0), "raw" (count desc)
    """
    try:
        import csv as _csv
        stat_path = f"stock_stat_tz_wlnbb_{universe}_{tf}.csv"
        if not os.path.exists(stat_path):
            stat_path = f"stock_stat_tz_wlnbb_{tf}.csv"
        if not os.path.exists(stat_path):
            return {"rows": [], "error": "No stock_stat_tz_wlnbb CSV found."}

        with open(stat_path, newline="", encoding="utf-8") as f:
            rows = list(_csv.DictReader(f))

        from analyzers.tz_wlnbb.replay import _body_wick_perf, _gap_range_perf, _line5_perf, _safe_float
        if kind == "gap_range":
            perf = _gap_range_perf(rows, min_count=min_count)
        elif kind == "line5":
            perf = _line5_perf(rows, min_count=min_count)
        else:
            perf = _body_wick_perf(rows, min_count=min_count)

        if sort == "top":
            out = [r for r in perf if (_safe_float(r.get("fail_10d_rate")) or 0) < 20]
            out.sort(key=lambda x: -(_safe_float(x.get("avg_ret_10d")) or 0))
        elif sort == "bad":
            out = [r for r in perf if (_safe_float(r.get("avg_ret_10d")) or 0) < 0]
            out.sort(key=lambda x: (_safe_float(x.get("avg_ret_10d")) or 0))
        else:
            out = sorted(perf, key=lambda x: -(x.get("count") or 0))

        return {
            "rows": out[:limit],
            "total": len(perf),
            "kind": kind,
            "min_count": min_count,
            "stat_path": stat_path,
        }
    except Exception as exc:
        log.exception("tz-wlnbb replay-perf error")
        return {"rows": [], "error": str(exc)}


@app.get("/api/tz-wlnbb/debug")
def api_tz_wlnbb_debug(ticker: str, date: str = "", tf: str = "1d", universe: str = "sp500"):
    """Return detailed signal breakdown for a specific ticker/date."""
    try:
        import csv as _csv
        stat_path = f"stock_stat_tz_wlnbb_{universe}_{tf}.csv"
        if not os.path.exists(stat_path):
            # fallback to old naming
            stat_path = f"stock_stat_tz_wlnbb_{tf}.csv"
        if not os.path.exists(stat_path):
            return {"error": "No stock_stat_tz_wlnbb CSV found."}

        with open(stat_path, newline="", encoding="utf-8") as f:
            reader = _csv.DictReader(f)
            rows = [r for r in reader if r.get("ticker", "").upper() == ticker.upper()]

        if not rows:
            return {"error": f"No data for {ticker}"}

        if date:
            rows = [r for r in rows if r.get("date", "") == date]
        else:
            rows = sorted(rows, key=lambda x: x.get("date", ""))[-1:]

        if not rows:
            return {"error": f"No data for {ticker} on {date}"}

        return {"ticker": ticker, "date": date, "rows": rows}
    except Exception as exc:
        log.exception("tz-wlnbb debug error")
        raise HTTPException(status_code=500, detail=str(exc))


# ── TZ/WLNBB Replay ──────────────────────────────────────────────────────────

_tz_replay_state: dict = {"running": False, "output": None, "error": None}


@app.post("/api/tz-wlnbb/replay")
def api_tz_wlnbb_replay(
    background_tasks: BackgroundTasks,
    universe: str = "sp500",
    tf: str = "1d",
    nasdaq_batch: str = "",
):
    global _tz_replay_state
    if _tz_replay_state.get("running"):
        raise HTTPException(status_code=409, detail="Replay already running")
    background_tasks.add_task(_run_tz_wlnbb_replay, universe, tf, nasdaq_batch)
    return {"status": "started", "nasdaq_batch": nasdaq_batch or None}


def _run_tz_wlnbb_replay(universe: str, tf: str, nasdaq_batch: str = ""):
    global _tz_replay_state
    _tz_replay_state = {"running": True, "output": None, "error": None, "nasdaq_batch": nasdaq_batch or None}
    try:
        import csv as _csv
        from analyzers.tz_wlnbb.replay import generate_replay_zip
        stat_path = _tz_batch_stat_path(universe, tf, nasdaq_batch)
        if not os.path.exists(stat_path):
            # fallback to old naming convention
            stat_path = f"stock_stat_tz_wlnbb_{universe}_{tf}.csv"
        if not os.path.exists(stat_path):
            # last-resort fallback
            stat_path = f"stock_stat_tz_wlnbb_{tf}.csv"
        if not os.path.exists(stat_path):
            _tz_replay_state["error"] = (
                f"{_tz_batch_stat_path(universe, tf, nasdaq_batch)} not found — "
                "run generate-stock-stat first"
            )
            return
        rows = []
        with open(stat_path, newline="", encoding="utf-8") as f:
            reader = _csv.DictReader(f)
            for row in reader:
                rows.append(row)
        # Defensive ticker normalization: preserve string values like "NA",
        # coerce NaN-floats / missing to empty string.
        for row in rows:
            t = row.get("ticker")
            if t is None or (isinstance(t, float) and t != t):
                row["ticker"] = ""
            else:
                row["ticker"] = str(t)
        if not rows:
            _tz_replay_state["error"] = (
                f"TZ_WLNBB_ANALYZER_FAILURE: {stat_path} has zero data rows — "
                "run generate-stock-stat first and verify it completes successfully"
            )
            log.error(_tz_replay_state["error"])
            return
        ticker_count = len(set(r.get("ticker", "") for r in rows))
        log.info(
            "tz_wlnbb replay: loaded %d rows from %d tickers from %s (batch=%s)",
            len(rows), ticker_count, stat_path, nasdaq_batch or "none",
        )
        out = _tz_batch_replay_path(universe, tf, nasdaq_batch)
        generate_replay_zip(
            rows, output_path=out, universe=universe, tf=tf,
            ticker_count=ticker_count, nasdaq_batch=nasdaq_batch,
        )

        # ── Append whitelist CSVs to the replay ZIP ──────────────────────────
        # Generate composite/seq4/composite_seq4 whitelists+blacklists from
        # the same stock_stat CSV, then embed them in the analytics ZIP.
        # Also writes them to disk so the scanner's composite_seq4 lookup
        # can find them on next run.
        try:
            import tempfile
            import zipfile
            from tz_intelligence.whitelist_builder import build_whitelists
            from tz_intelligence.final_normalizer import reload_comp_seq4_lookup

            with tempfile.TemporaryDirectory() as tmp:
                wl_result = build_whitelists(stat_path, tmp)
                wl_files = [
                    "composite_whitelist.csv", "composite_blacklist.csv",
                    "seq4_whitelist.csv",      "seq4_blacklist.csv",
                    "composite_seq4_whitelist.csv",
                    "composite_seq4_blacklist.csv",
                    "composite_seq4_stats.csv",
                    "aio_suffix_performance.csv",
                ]
                with zipfile.ZipFile(out, "a", zipfile.ZIP_DEFLATED) as zf:
                    for name in wl_files:
                        p = os.path.join(tmp, name)
                        if os.path.exists(p):
                            zf.write(p, arcname=name)
                            # Also persist to disk so scanner can use it
                            try:
                                import shutil
                                shutil.copy(p, name)
                            except Exception:
                                pass
            # Reload the composite_seq4 lookup so subsequent scans see fresh data
            try:
                n_loaded = reload_comp_seq4_lookup()
                log.info("composite_seq4 lookup reloaded: %d entries", n_loaded)
            except Exception:
                pass
            log.info("whitelists embedded in replay ZIP: %s", wl_result)
        except Exception as wl_exc:
            log.warning("whitelist embedding skipped (non-fatal): %s", wl_exc)

        _tz_replay_state["output"] = out
    except Exception as exc:
        log.exception("tz_wlnbb replay failed")
        _tz_replay_state["error"] = str(exc)
    finally:
        _tz_replay_state["running"] = False


@app.get("/api/tz-wlnbb/replay/status")
def api_tz_wlnbb_replay_status():
    return _tz_replay_state


@app.get("/api/tz-wlnbb/download/{filename}")
def api_tz_wlnbb_download(filename: str):
    from fastapi.responses import FileResponse
    # Safety: only allow tz_wlnbb files
    if not (filename.startswith("replay_tz_wlnbb_") or filename.startswith("stock_stat_tz_wlnbb_")):
        raise HTTPException(status_code=403, detail="Not allowed")
    path = os.path.join(os.path.dirname(__file__), filename)
    if not os.path.exists(path):
        # Try current working directory
        path = filename
    if not os.path.exists(path):
        raise HTTPException(status_code=404, detail="File not found")
    return FileResponse(path, filename=filename)


@app.get("/api/code-version")
def api_code_version():
    """Returns the active code's signal-engine version + fingerprint of the
    final_reason fix and stale-filter so deployments can be verified."""
    from analyzers.tz_wlnbb.config import TZ_WLNBB_VERSION, Z_PRIORITY
    from analyzers.tz_wlnbb.build_marker import BUILD_MARKER, BUILD_INFO
    fingerprint = {
        "build_marker": BUILD_MARKER,
        "build_info": BUILD_INFO,
        "tz_wlnbb_version": TZ_WLNBB_VERSION,
        "z_priority": Z_PRIORITY,
        "z8_present": "Z8" in Z_PRIORITY,  # must be False
        "final_normalizer_has_guardrail": _check_final_normalizer_fix(),
        "scanner_has_stale_filter": _check_scanner_stale_filter(),
        "pivot_swing_module_present": _check_pivot_module(),
    }
    return fingerprint


def _check_final_normalizer_fix() -> bool:
    try:
        import inspect
        from tz_intelligence import final_normalizer as fn
        src = inspect.getsource(fn.normalize_final_action)
        return ("gates_actually_passed" in src
                and "GATES_PASS reserved ONLY for true pass rows" in src
                and "make the WATCH_HIGH:GATES_PASS bug impossible to ship" in src)
    except Exception:
        return False


def _check_scanner_stale_filter() -> bool:
    try:
        import inspect
        from tz_intelligence import scanner as sc
        src = inspect.getsource(sc)
        return ("max_stale_trading_days" in src
                and "_count_trading_days_between" in src
                and "scan_as_of_date" in src)
    except Exception:
        return False


def _check_pivot_module() -> bool:
    try:
        from analyzers.pivot_swing.pivot_analytics import run_pivot_analytics  # noqa
        return True
    except Exception:
        return False


@app.get("/api/tz-intelligence/scan")
def api_tz_intelligence_scan(
    universe: str = "sp500",
    tf: str = "1d",
    nasdaq_batch: str = "",
    min_price: float = 0,
    max_price: float = 1e9,
    min_volume: float = 0,
    role_filter: str = "all",
    scan_mode: str = "latest",
    limit: int = 500,
    debug: bool = False,
    max_stale_trading_days: int = 2,
):
    """Classify TZ/WLNBB bars using the Signal Intelligence matrix.

    scan_mode='latest'  — one result per ticker (most recent bar).
    scan_mode='history' — all historical classified events.
    """
    # nasdaq_gt5 always enforces close >= 5
    if universe == "nasdaq_gt5":
        min_price = max(min_price, 5.0)
    try:
        from tz_intelligence.scanner import run_intelligence_scan
        result = run_intelligence_scan(
            universe=universe,
            tf=tf,
            nasdaq_batch=nasdaq_batch,
            min_price=min_price,
            max_price=max_price,
            min_volume=min_volume,
            role_filter=role_filter,
            scan_mode=scan_mode,
            limit=limit,
            debug=debug,
            max_stale_trading_days=max_stale_trading_days,
        )
        # ── Tag every row + the response with the active build marker ─────────
        from analyzers.tz_wlnbb.build_marker import BUILD_MARKER, BUILD_INFO
        result["build_marker"] = BUILD_MARKER
        result["build_info"] = BUILD_INFO
        for _r in result.get("results", []) or []:
            _r["build_marker"] = BUILD_MARKER

        # ── Defensive post-scan repair pass ───────────────────────────────────
        # Any row whose final_reason still contains the legacy "GATES_PASS"
        # token while gates actually failed gets repaired here. This protects
        # against stale process state or any racing code path.
        repaired = 0
        for r in result.get("results", []) or []:
            fr = str(r.get("final_reason", "") or "")
            vg = str(r.get("volume_gate_status", "") or "")
            ag = str(r.get("abr_gate_status", "") or "")
            if fr in ("GATES_PASS", "WATCH_HIGH:GATES_PASS", "GO:GATES_PASS") and (vg != "PASS" or ag != "PASS"):
                downgrade_reason = str(r.get("downgrade_reason", "") or "")
                parts = [p for p in downgrade_reason.split(" | ") if p]
                if vg != "PASS":
                    parts.append(f"VOL_GATE:{vg}")
                if ag != "PASS":
                    parts.append(f"ABR_GATE:{ag}")
                fa = str(r.get("final_action", "") or "")
                prefix = "GO:" if fa == "GO" else "WATCH_HIGH:" if fa == "WATCH_HIGH" else ""
                r["final_reason"] = prefix + (" | ".join(parts) if parts else "GATES_FAILED")
                repaired += 1
        if repaired:
            result.setdefault("debug", {})["post_scan_repair_count"] = repaired
            log.warning("post-scan repair: rewrote %d rows with bad GATES_PASS", repaired)
        return result
    except Exception as exc:
        log.exception("tz-intelligence scan error")
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/pullback-miner/scan")
def api_pullback_miner_scan(
    universe:  str   = Query("sp500"),
    tf:        str   = Query("1d"),
    min_price: float = Query(0.0),
    max_price: float = Query(1e9),
    limit:     int   = Query(500),
):
    """
    Pullback Pattern Miner — Phase 1.

    Discovers 4-bar and 5-bar TZ/WLNBB pullback continuation patterns from
    the stock_stat CSV. Returns CONFIRMED_PULLBACK and ANECDOTAL_PULLBACK
    evidence tiers; top-3 per ticker sorted by tier then score.
    """
    try:
        from analyzers.pullback_miner.miner import run_pullback_scan
        return run_pullback_scan(
            universe=universe,
            tf=tf,
            min_price=min_price,
            max_price=max_price,
            limit=limit,
        )
    except Exception as exc:
        log.exception("pullback-miner scan error")
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/pullback-miner/report")
def api_pullback_miner_report():
    """
    Run pullback scan for SP500/1d and NASDAQ_GT5/1d and write output CSVs.
    Returns summary with output file paths, counts, and top-20 global patterns.
    """
    try:
        from analyzers.pullback_miner.miner import run_and_report
        result = run_and_report(
            universe_tf_pairs=[("sp500", "1d"), ("nasdaq_gt5", "1d")],
            out_dir=".",
        )
        return result
    except Exception as exc:
        log.exception("pullback-miner report error")
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/rare-reversal/scan")
def api_rare_reversal_scan(
    universe:  str   = Query("sp500"),
    tf:        str   = Query("1d"),
    min_price: float = Query(0.0),
    max_price: float = Query(1e9),
    limit:     int   = Query(200),
):
    """
    Mine rare bottom-reversal patterns from the stock_stat CSV.

    Extends each known 4-bar SEQ4 pattern left by 1–2 bars (ext5, ext6),
    measures bottom quality (sequence low vs 10/20-bar context), and returns
    evidence-tiered results (CONFIRMED_RARE, ANECDOTAL_RARE, FORMING_PATTERN).
    """
    try:
        from analyzers.rare_reversal.miner import run_rare_reversal_scan
        return run_rare_reversal_scan(
            universe=universe,
            tf=tf,
            min_price=min_price,
            max_price=max_price,
            limit=limit,
        )
    except Exception as exc:
        log.exception("rare-reversal scan error")
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/ultra-scan/reset")
def api_ultra_scan_reset(force: bool = Query(False)):
    """Manually clear the ULTRA `running` flag if a scan got stuck.

    Without `force=true`, refuses to clear a state younger than 60s
    (avoids killing a healthy fresh scan). `force=true` clears
    unconditionally — use when you're certain the background job is dead.
    """
    from ultra_orchestrator import reset_ultra_state
    return reset_ultra_state(force=force)


@app.post("/api/ultra-scan/trigger")
def api_ultra_scan_trigger(
    background_tasks: BackgroundTasks,
    universe:        str   = Query("sp500"),
    tf:              str   = Query("1d"),
    lookback_n:      int   = Query(5),
    partial_day:     bool  = Query(False),
    min_volume:      float = Query(0.0),
    min_store_score: float = Query(5.0),
    nasdaq_batch:    str   = Query(""),
):
    """ULTRA Stage 1: trigger a Turbo-only scan.

    Stage 2 enrichment (TZ/WLNBB stock_stat + TZ/WLNBB / TZ Intelligence /
    Pullback / Rare Reversal) is run separately via
    /api/ultra-scan/enrich for a chosen subset of tickers, so the heavy
    secondary modules never run for the full universe.

    Runs as a background task; poll /api/ultra-scan/status.
    """
    from ultra_orchestrator import get_ultra_status, run_ultra_scan_job
    if get_ultra_status().get("running"):
        raise HTTPException(status_code=409,
            detail="ULTRA scan already running — if it's stuck, POST "
                   "/api/ultra-scan/reset?force=true to clear it")
    background_tasks.add_task(
        run_ultra_scan_job,
        universe=universe, tf=tf, lookback_n=lookback_n,
        partial_day=partial_day, min_volume=min_volume,
        min_store_score=min_store_score, nasdaq_batch=nasdaq_batch,
    )
    return {
        "status":       "ULTRA Stage 1 (Turbo) started",
        "stage":        "turbo",
        "universe":     universe,
        "tf":           tf,
        "nasdaq_batch": nasdaq_batch or None,
    }


class _UltraEnrichBody(BaseModel):
    universe:     str   = "sp500"
    tf:           str   = "1d"
    nasdaq_batch: str   = ""
    tickers:      list[str] = []
    direction:    str   = "all"   # accepted for future filtering; not enforced server-side
    min_price:    float = 0.0
    max_price:    float = 1e9
    min_volume:   float = 0.0
    stock_stat_bars: int = 500
    max_workers:  int   = 4


@app.post("/api/ultra-scan/enrich")
def api_ultra_scan_enrich(
    body: _UltraEnrichBody,
    background_tasks: BackgroundTasks,
):
    """ULTRA Stage 2: enrich a subset of tickers with TZ/WLNBB / TZ
    Intelligence / Pullback / Rare Reversal. Subset stock_stat is generated
    (or extracted from canonical) at an ULTRA-private path; the canonical
    stock_stat file is never overwritten."""
    from ultra_orchestrator import get_ultra_status, run_ultra_enrich_job
    if get_ultra_status().get("running"):
        raise HTTPException(status_code=409,
            detail="ULTRA scan/enrich already running — POST "
                   "/api/ultra-scan/reset?force=true to clear if stuck")
    if not body.tickers:
        raise HTTPException(status_code=400, detail="tickers list is empty")
    background_tasks.add_task(
        run_ultra_enrich_job,
        tickers=body.tickers,
        universe=body.universe, tf=body.tf, nasdaq_batch=body.nasdaq_batch,
        min_price=body.min_price, max_price=body.max_price,
        min_volume=body.min_volume, stock_stat_bars=body.stock_stat_bars,
        max_workers=body.max_workers,
    )
    return {
        "status":   "ULTRA Stage 2 (enrich) started",
        "stage":    "enrich",
        "universe": body.universe,
        "tf":       body.tf,
        "tickers":  len(body.tickers),
    }


@app.get("/api/ultra-scan/enrich-status")
def api_ultra_scan_enrich_status():
    """Alias for /api/ultra-scan/status; convenient for the frontend's
    enrich-only progress polling."""
    from ultra_orchestrator import get_ultra_status
    return get_ultra_status()


@app.get("/api/ultra-scan/status")
def api_ultra_scan_status():
    from ultra_orchestrator import get_ultra_status
    return get_ultra_status()


def _attach_ultra_v3(results: list) -> list:
    """(Re)compute ultra_score_v3 on serve. Injects the 🏆RS/🎯cluster/🎋TLS/💥vol axes from the
    cached edge frame and runs the reweighted ranker. Cheap (dict lookup + arithmetic).

    2026-07-27: this used to SKIP rows that already carried a v3 value, which meant a cached
    scan kept serving scores from an older formula — after the volume-event refinement the UI
    still showed the pre-change reasons. v3 is pure and cheap, so always recompute: the served
    score is then guaranteed to match the current formula."""
    try:
        from ultra_orchestrator import _v3_axes_map
        from ultra_score import compute_ultra_score_v3, compute_score_hits
        axmap = _v3_axes_map()
        for r in results:
            tk = r.get("ticker")
            ax = axmap.get(tk) if tk else None
            if ax:
                for _k, _v in ax.items():
                    r.setdefault(_k, _v)   # fill missing axes, never override scan-time values
            v3 = compute_ultra_score_v3(r)
            r["ultra_score_v3"]         = v3["ultra_score_v3"]
            r["ultra_score_v3_band"]    = v3["ultra_score_v3_band"]
            r["ultra_score_v3_reasons"] = v3["ultra_score_v3_reasons"]
            r["ultra_score_v3_core"]    = v3.get("ultra_score_v3_core")   # 🎲 reads this (SCORE_AUDIT_V1)
            # 🎲 score-hits rides along: same inputs, and v3 is one of its six components,
            # so it has to be recomputed whenever v3 is.
            r.update(compute_score_hits(r))
    except Exception:
        log.debug("ultra v3 serve-attach skipped", exc_info=True)
    return results


def _enrich_rank(results: list, tf: str = "1d") -> list:
    """🏅 RANK_V1 (2026-09-07, sealed family, user OK): expected edge of the row's fire from the A state table,
    as a percentile of the day's fires. Same warm frame + SETUPS registry as the EDGE chips; cold frame → nothing."""
    if tf != "1d":
        return results
    try:
        from rank_v1 import rank_map, rank_for
        rm = rank_map()
        if not rm:
            return results
        asof = max(d for _, d in rm.keys())
        for r in results:
            hit = rank_for(rm, r.get("ticker"), r.get("scan_date") or r.get("date"), asof)
            if hit:
                r.update(hit)
    except Exception:
        log.debug("rank enrich skipped", exc_info=True)
    return results


def _enrich_edges(results: list, tf: str = "1d") -> list:
    """Attach TODAY's validated Edge-board fires to each Ultra row (2026-07-26) — the SAME
    edge_replay masks the backtest + Superchart + CSV use (backtest == display, no drift).
    Fills the Ultra EDGE column + the 'edge'/'edgerev' buy filters, which were unwired until
    now. 1d only (edges are daily-defined). One warm-frame pass via latest_edges_map (cheap);
    a cold frame → {} so the scan never blocks. New edges flow in automatically via DISPLAY_SETUPS."""
    if tf != "1d":
        return results
    try:
        from edge_replay import latest_edges_map, latest_atr_map
        emap = latest_edges_map(lookback=2, build=False)   # {ticker: [(code, age_bars)]}
        amap = latest_atr_map()                            # {ticker: atr_pct} for the time-to-target forecast
        _REV = ("QZC", "D+L1", "RTB", "RTB🟡", "P55")               # location-reversal edges (per EDGE🟢 combo)
        for r in results:
            tk = (r.get("ticker") or "").upper()
            fires = emap.get(tk) or []
            codes = [c for (c, age) in fires if age <= 1]   # fired today (as_of) / prior close
            if codes:
                r["edges"]   = codes
                r["edge_n"]  = len(codes)
                if r.get("rev_buy") and any(c in _REV for c in codes):
                    r["edge_rev"] = True
            ap = amap.get(tk)
            if ap:
                r["atr_pct"] = ap                           # ATR14/close → client-side time-to-target forecast
        # ⛔ no-volume-event flag on the LATEST bar (see api_bar_signals for the validation).
        # Warm-frame only: a cold frame would mean a multi-minute build inside a scan request.
        try:
            import edge_replay as _ER
            if (60, 3_000_000) in _ER._CACHE:
                _dry = _ER._load_intraday_lines()[4]
                grp, _as_of = _ER._frame(60, 3_000_000)
                for r in results:
                    tk = (r.get("ticker") or "").upper()
                    g = grp.get(tk)
                    if g is not None and len(g):
                        d = str(g["date"].iloc[-1])[:10]
                        r["no_vol_event"] = (f"{tk}|{d}" in _dry)
        except Exception:
            log.debug("ultra vol-event flag skipped", exc_info=True)
        # 📐 oscillator-divergence state (2026-07-28): the 🟢 buy edge (bull divergence +
        # 🏆RS + oversold, +2.58/5-5yr) and the 🔻 top suppressor (bear divergence + RS
        # BROKEN + rsi>65, −2.94/pf0.85/2-6yr — never open a long / consider exiting).
        try:
            _dv = _ER.latest_div_map(lookback=5)
            for r in results:
                d = _dv.get((r.get("ticker") or "").upper())
                if d:
                    r["div_buy"]  = d.get("buy")
                    r["div_deep"] = d.get("deep") is not None
                    r["div_top"]  = d.get("top")
                    r["div_rsi_lo"] = d.get("rsi_lo")
                    r["div_rsi_hi"] = d.get("rsi_hi")
        except Exception:
            log.debug("ultra divergence attach skipped", exc_info=True)
    except Exception:
        log.debug("ultra edge serve-attach skipped", exc_info=True)
    return results


@app.get("/api/ultra-scan/results")
def api_ultra_scan_results(
    universe:     str = Query("sp500"),
    tf:           str = Query("1d"),
    nasdaq_batch: str = Query(""),
    # ── 260523 filter params ────────────────────────────────────────────────
    ad_fresh:   Optional[bool] = None,
    ad_cluster: Optional[bool] = None,
    wyc_phase:  Optional[str]  = None,
    wyc_spring: Optional[bool] = None,
    wyc_sos:    Optional[bool] = None,
    wyc_acc_tr: Optional[bool] = None,
    swing_type: Optional[str]  = None,
    # 260523 v3.5 PREBREAK + WYC additional
    prebreak_prime:  Optional[bool] = None,
    prebreak_ready:  Optional[bool] = None,
    prebreak_watch:  Optional[bool] = None,
    pb_lvbo:         Optional[bool] = None,
    pb_stop_cause:   Optional[bool] = None,
    pb_wvf_confirm:  Optional[bool] = None,
    pb_macro_penalty:Optional[bool] = None,
    wyc_in_tr:       Optional[bool] = None,
    wyc_sow:         Optional[bool] = None,
    atomic_lookback: int = 10,
):
    """Return the most recently merged ULTRA results for this (universe, tf,
    batch). Falls back to DB when memory cache is empty (survives restart)."""
    try:
        from ultra_orchestrator import get_ultra_results, load_latest_ultra_scan_from_db
        resp = get_ultra_results(universe=universe, tf=tf, nasdaq_batch=nasdaq_batch)
        # Memory cache miss — try loading persisted scan from DB
        if not resp.get("results"):
            try:
                if load_latest_ultra_scan_from_db(universe, tf, nasdaq_batch):
                    resp = get_ultra_results(universe=universe, tf=tf, nasdaq_batch=nasdaq_batch)
            except Exception as _db_exc:
                log.warning("ultra-scan/results DB fallback error: %s", _db_exc)

        # ── 260523 enrichment + filter ─────────────────────────────────────
        results = resp.get("results") or []
        if results:
            results = _enrich_with_260523(results, universe, tf, nasdaq_batch)
            results = _enrich_wyckoff_phase(results, universe)
            warnings_260523 = _diagnose_260523_columns(
                results,
                requested={
                    "ad_fresh": ad_fresh, "ad_cluster": ad_cluster,
                    "wyc_phase": wyc_phase, "wyc_spring": wyc_spring,
                    "wyc_sos": wyc_sos, "wyc_acc_tr": wyc_acc_tr,
                    "swing_type": swing_type,
                    "prebreak_prime": prebreak_prime, "prebreak_ready": prebreak_ready,
                    "prebreak_watch": prebreak_watch,
                    "pb_lvbo": pb_lvbo, "pb_stop_cause": pb_stop_cause,
                    "pb_wvf_confirm": pb_wvf_confirm, "pb_macro_penalty": pb_macro_penalty,
                    "wyc_in_tr": wyc_in_tr, "wyc_sow": wyc_sow,
                },
            )
            results = _apply_260523_filters(
                results,
                ad_fresh=ad_fresh, ad_cluster=ad_cluster,
                wyc_phase=wyc_phase, wyc_spring=wyc_spring,
                wyc_sos=wyc_sos, wyc_acc_tr=wyc_acc_tr,
                swing_type=swing_type,
                prebreak_prime=prebreak_prime, prebreak_ready=prebreak_ready,
                prebreak_watch=prebreak_watch,
                pb_lvbo=pb_lvbo, pb_stop_cause=pb_stop_cause,
                pb_wvf_confirm=pb_wvf_confirm, pb_macro_penalty=pb_macro_penalty,
                wyc_in_tr=wyc_in_tr, wyc_sow=wyc_sow,
            )
            results = _enrich_prebreak_scores(results, universe)   # V2/V3 from DB (Turbo cache lacks them)
            results = _enrich_atomic(results, universe, lookback_n=atomic_lookback)
            results = _enrich_atomic_short(results, universe, lookback_n=atomic_lookback)
            results = _enrich_capitulation(results, universe, lookback_n=atomic_lookback)
            results = _enrich_momentum(results, universe, lookback_n=atomic_lookback)
            results = _enrich_vol3rise(results, universe, lookback_n=atomic_lookback)
            _attach_ultra_v3(results)   # reweighted ranker — fill on serve for pre-change caches
            _enrich_edges(results, tf)  # attach TODAY's Edge-board fires → EDGE column + edge filters
            _enrich_rank(results, tf)   # 🏅 RANK_V1 percentile of today's fires (sealed A table)
            if tf == "1d":              # BYY / SYY (2026-11-23, user): zone-P89 follow-through on the last 2 bars → BYY/SYY filters
                try:
                    from zone_p89_yy import attach_latest as _zyy_attach_latest
                    _zyy_attach_latest(results)
                except Exception:
                    log.debug("ultra zyy attach skipped", exc_info=True)
            if tf == "1d":              # 💥15m O / C / M of the latest session → 🟦/🟧/🟪 filters
                try:
                    from vol15_latest import attach as _v15
                    _v15(results)
                except Exception:
                    log.debug("ultra vol15 attach skipped", exc_info=True)
                try:                    # ⚖️ evidence count (BOTTOM_EVIDENCE_V1) — after edges + 🔄+ are on the row
                    from evidence import attach_latest as _evl
                    _evl(results)
                except Exception:
                    log.debug("ultra evidence attach skipped", exc_info=True)
                try:                    # DU/PU/PUP/PUU/DUU/DUP for the latest bar (data/pd_seq.parquet, nightly)
                    from pd_seq import attach_latest as _pdl
                    _pdl(results)
                except Exception:
                    log.debug("ultra pd_seq attach skipped", exc_info=True)
                try:                    # 🅡 RITA codes of the latest bar (data/rita_signals.parquet, nightly)
                    from rita import attach_latest as _ritl
                    _ritl(results)
                except Exception:
                    log.debug("ultra rita attach skipped", exc_info=True)
                try:                    # F·P: Focus 1-2-3-4 and Pullback P1-P3 of the last 10 days (step_row.py, nightly file)
                    from step_row import attach_latest as _fpl
                    _fpl(results)
                except Exception:
                    log.debug("ultra step row attach skipped", exc_info=True)
                try:                    # BOX7: narrow weekly zone and the weekly close out of it (week_box.py, nightly file)
                    from week_box import attach_latest as _wbl
                    _wbl(results)
                except Exception:
                    log.debug("ultra week box attach skipped", exc_info=True)
                try:                    # 🧩 STRUCT marks of the scan date (data/struct_signals.parquet, nightly)
                    from struct_signals import attach_latest as _stl
                    _stl(results)
                except Exception:
                    log.debug("ultra struct attach skipped", exc_info=True)
                try:                    # 🛤 PATH open at the store's last bar (data/swing_path.parquet, nightly, display only)
                    from swing_path import attach_latest as _spl
                    _spl(results)
                except Exception:
                    log.debug("ultra swing path attach skipped", exc_info=True)
                try:                    # 〽️ EW 1D / 1W state at the store's last bar (data/elliott_state.parquet, nightly, display only)
                    from elliott import attach_latest as _ewl
                    _ewl(results)
                except Exception:
                    log.debug("ultra elliott attach skipped", exc_info=True)
                try:                    # ⤒R upper-wick rejection → green reclaim bar on the scan date (wick2.py, display only)
                    from wick2 import attach_latest as _uwrl
                    _uwrl(results)
                except Exception:
                    log.debug("ultra uwr attach skipped", exc_info=True)
                try:                    # 🎚 row scores A / B / C of the scan date (row_score.py, nightly lake N6.1)
                    from row_score import attach_latest as _rsl
                    _rsl(results)
                except Exception:
                    log.debug("ultra row score attach skipped", exc_info=True)
                try:                    # 〰 RSI-C: newest 1D coil-retest signal of the last 5 sessions + 1H / 4H washout (rsi_coil.py)
                    from rsi_coil import attach_latest as _rcl
                    _rcl(results)
                except Exception:
                    log.debug("ultra rsi-coil attach skipped", exc_info=True)
            resp["results"] = results
            if warnings_260523:
                existing = list(resp.get("warnings") or [])
                resp["warnings"] = existing + warnings_260523
                resp["warnings_260523"] = warnings_260523
        return resp
    except Exception as exc:
        log.exception("ultra-scan/results error")
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/ultra-scan")
def api_ultra_scan(
    universe:     str = Query("sp500"),
    tf:           str = Query("1d"),
    nasdaq_batch: str = Query(""),
):
    """Convenience alias for /api/ultra-scan/results — returns the cached
    ULTRA response for this (universe, tf, batch). The main UX is
    trigger → status → results, like Turbo."""
    try:
        from ultra_orchestrator import get_ultra_results
        return get_ultra_results(universe=universe, tf=tf, nasdaq_batch=nasdaq_batch)
    except Exception as exc:
        log.exception("ultra-scan error")
        raise HTTPException(status_code=500, detail=str(exc))


# ─── Sequence scan ───────────────────────────────────────────────────────────
#
# Universe-wide N-bar T/Z sequence analyzer. Consumes the canonical
# stock_stat_tz_wlnbb / bulk Stock Stat CSV (no OHLCV re-fetch).
#
# State model intentionally mirrors Turbo / Stock Stat / Replay: a module-
# level dict for the live run + a per-cache-key dict for completed runs.
# We deliberately do NOT use SQLite here — the earlier SQLite path silently
# failed on Postgres (Railway), causing /status to fall through to "not_run"
# right after the worker finished. Plain in-memory keeps the screener in
# lockstep with the rest of the app and survives across status polls.

from datetime import datetime, timezone
from threading import Lock as _SeqLock
_seq_state: dict = {
    "running":      False,
    "cache_key":    None,
    "progress":     0,
    "total":        0,
    "started_at":   None,
    "completed_at": None,
    "error":        None,
    "params":       {},
    "stat_path":    None,
}
# Completed runs, keyed by cache_key. Holds the same shape /status expects
# plus 'results'. Capped to keep memory bounded.
_seq_results: dict[str, dict] = {}
_SEQ_RESULTS_CAP = 8
_seq_state_lock = _SeqLock()


def _seq_cache_key(universe: str, tf: str, seq_len: int, mode: str,
                   min_count: int, nasdaq_batch: str = "",
                   years: str = "", months: str = "",
                   rsi_min: str = "", rsi_max: str = "", l_sig: str = "",
                   price_min: str = "", price_max: str = "", robust: str = "") -> str:
    parts = [universe, tf, str(seq_len), mode, str(min_count)]
    if nasdaq_batch:
        parts.append(nasdaq_batch)
    if years:
        parts.append("y" + ",".join(sorted(y for y in years.split(",") if y.strip())))
    if months:
        parts.append("m" + ",".join(sorted(m for m in months.split(",") if m.strip())))
    if rsi_min or rsi_max:
        parts.append(f"r{rsi_min}-{rsi_max}")
    if l_sig:
        parts.append("L" + ",".join(sorted(x.strip().upper() for x in l_sig.split(",") if x.strip())))
    if price_min or price_max:
        parts.append(f"p{price_min}-{price_max}")
    if robust:
        parts.append("ROB")
    return "|".join(parts)


def _seq_store_completed(cache_key: str, payload: dict) -> None:
    """Save a completed run, evicting the oldest entry beyond the cap."""
    with _seq_state_lock:
        _seq_results[cache_key] = payload
        if len(_seq_results) > _SEQ_RESULTS_CAP:
            # Evict oldest by completed_at (or insertion order)
            try:
                victim = min(_seq_results.items(),
                             key=lambda kv: kv[1].get("completed_at") or "")[0]
                _seq_results.pop(victim, None)
            except Exception:
                # Fall back to popping the first key
                first_key = next(iter(_seq_results))
                _seq_results.pop(first_key, None)


def _run_sequence_scan_bg(cache_key: str, universe: str, tf: str,
                          seq_len: int, mode: str, min_count: int,
                          nasdaq_batch: str, years: str = "", months: str = "",
                          rsi_min: str = "", rsi_max: str = "", l_sig: str = "",
                          price_min: str = "", price_max: str = "", robust: bool = False) -> None:
    """Background worker. Updates the live ``_seq_state`` for progress polls,
    and on completion stores the result in ``_seq_results[cache_key]`` so
    /status and /results can return it after the worker exits."""
    from sequence_engine import run_sequence_scan
    started = datetime.now(timezone.utc).isoformat()

    with _seq_state_lock:
        _seq_state.update({
            "running": True, "cache_key": cache_key,
            "progress": 0, "total": 0,
            "started_at": started, "completed_at": None, "error": None,
            "stat_path": None,
            "params": {
                "universe": universe, "tf": tf, "seq_len": seq_len,
                "mode": mode, "min_count": min_count,
                "nasdaq_batch": nasdaq_batch or None,
            },
        })

    def _on_progress(done: int, total: int) -> None:
        with _seq_state_lock:
            _seq_state["progress"] = done
            _seq_state["total"]    = total

    try:
        out = run_sequence_scan(
            universe=universe, tf=tf, seq_len=seq_len, mode=mode,
            min_count=min_count, nasdaq_batch=nasdaq_batch,
            progress_cb=_on_progress,
            years=[int(y) for y in years.split(",") if y.strip()] if years else None,
            months=[int(m) for m in months.split(",") if m.strip()] if months else None,
            rsi_min=float(rsi_min) if rsi_min else None,
            rsi_max=float(rsi_max) if rsi_max else None,
            l_sigs=[x for x in l_sig.split(",") if x.strip()] if l_sig else None,
            price_min=float(price_min) if price_min else None,
            price_max=float(price_max) if price_max else None,
            robust=robust,
        )
    except Exception as exc:
        log.exception("sequence-scan worker crashed")
        out = {"status": "error", "error": str(exc), "results": []}

    completed = datetime.now(timezone.utc).isoformat()
    with _seq_state_lock:
        total = _seq_state["total"]
        done  = _seq_state["progress"] or total

    stat_path_used = out.get("stat_path") or (
        ", ".join(out.get("tried_paths") or []) or None
    )
    final_status = out.get("status") or "error"
    if final_status == "ok":
        final_status = "done"

    _seq_store_completed(cache_key, {
        "status":        final_status,
        "started_at":    started,
        "completed_at":  completed,
        "tickers_done":  done,
        "tickers_total": total,
        "error":         None if final_status == "done" else out.get("error"),
        "stat_path":     stat_path_used,
        "tried_paths":   out.get("tried_paths") or [],
        "results":       out.get("results") or [],
        "params": {
            "universe": universe, "tf": tf, "seq_len": seq_len,
            "mode": mode, "min_count": min_count,
            "nasdaq_batch": nasdaq_batch or None,
        },
    })

    with _seq_state_lock:
        _seq_state["running"]      = False
        _seq_state["completed_at"] = completed
        _seq_state["error"]        = out.get("error")
        _seq_state["stat_path"]    = stat_path_used


@app.post("/api/sequence-scan/trigger")
def api_sequence_scan_trigger(
    background_tasks: BackgroundTasks,
    universe:     str = Query("sp500"),
    tf:           str = Query("1d"),
    seq_len:      int = Query(4, ge=2, le=6),
    min_count:    int = Query(10, ge=1),
    mode:         str = Query("type"),
    nasdaq_batch: str = Query(""),
    years:        str = Query(""),
    months:       str = Query(""),
    rsi_min:      str = Query(""),
    rsi_max:      str = Query(""),
    l_sig:        str = Query(""),
    price_min:    str = Query(""),
    price_max:    str = Query(""),
    robust:       bool = Query(False),
):
    """Start a universe-wide sequence scan. Reads the DuckDB `bars` base
    directly (any universe incl. all_us, any TF, optional year/month filter);
    falls back to the legacy Stock Stat CSV only for the plain no-filter case.
    Returns immediately; poll /api/sequence-scan/status for progress."""
    if mode not in ("type", "full", "full_l"):
        raise HTTPException(400, "mode must be 'type', 'full', or 'full_l'")
    if _seq_state.get("running"):
        raise HTTPException(409, "Another sequence scan is already running")
    cache_key = _seq_cache_key(universe, tf, seq_len, mode, min_count, nasdaq_batch,
                               years, months, rsi_min, rsi_max, l_sig, price_min, price_max,
                               "1" if robust else "")
    background_tasks.add_task(
        _run_sequence_scan_bg, cache_key, universe, tf, seq_len, mode,
        min_count, nasdaq_batch, years, months, rsi_min, rsi_max, l_sig, price_min, price_max,
        robust,
    )
    return {"status": "started", "cache_key": cache_key}


@app.get("/api/sequence-scan/status")
def api_sequence_scan_status(
    universe:     str = Query("sp500"),
    tf:           str = Query("1d"),
    seq_len:      int = Query(4),
    min_count:    int = Query(10),
    mode:         str = Query("type"),
    nasdaq_batch: str = Query(""),
    years:        str = Query(""),
    months:       str = Query(""),
    rsi_min:      str = Query(""),
    rsi_max:      str = Query(""),
    l_sig:        str = Query(""),
    price_min:    str = Query(""),
    price_max:    str = Query(""),
    robust:       bool = Query(False),
):
    """Live in-memory progress while a scan with this cache_key is running;
    cached completed-run state otherwise."""
    cache_key = _seq_cache_key(universe, tf, seq_len, mode, min_count, nasdaq_batch,
                               years, months, rsi_min, rsi_max, l_sig, price_min, price_max,
                               "1" if robust else "")
    with _seq_state_lock:
        live      = dict(_seq_state) if _seq_state.get("cache_key") == cache_key else None
        completed = dict(_seq_results.get(cache_key) or {}) or None
    if live and live.get("running"):
        total = max(int(live.get("total") or 1), 1)
        return {
            "status":     "running",
            "cache_key":  cache_key,
            "progress":   int(live.get("progress") or 0),
            "total":      int(live.get("total") or 0),
            "pct":        int((live.get("progress") or 0) / total * 100),
            "started_at": live.get("started_at"),
            "params":     live.get("params") or {},
        }
    if completed:
        total = max(int(completed.get("tickers_total") or 1), 1)
        return {
            "status":       completed.get("status") or "unknown",
            "cache_key":    cache_key,
            "progress":     int(completed.get("tickers_done") or 0),
            "total":        int(completed.get("tickers_total") or 0),
            "pct":          int((completed.get("tickers_done") or 0) / total * 100),
            "started_at":   completed.get("started_at"),
            "completed_at": completed.get("completed_at"),
            "error":        completed.get("error"),
            "stat_path":    completed.get("stat_path"),
            "tried_paths":  completed.get("tried_paths") or [],
            "params":       completed.get("params") or {},
        }
    return {"status": "not_run", "cache_key": cache_key,
            "progress": 0, "total": 0, "pct": 0}


@app.get("/api/sequence-scan/results")
def api_sequence_scan_results(
    universe:     str = Query("sp500"),
    tf:           str = Query("1d"),
    seq_len:      int = Query(4),
    min_count:    int = Query(10),
    mode:         str = Query("type"),
    nasdaq_batch: str = Query(""),
    limit:        int = Query(50, ge=1, le=10000),
    sort_by:      str = Query("score"),    # score|win_rate|count|ticker_count
    years:        str = Query(""),
    months:       str = Query(""),
    rsi_min:      str = Query(""),
    rsi_max:      str = Query(""),
    l_sig:        str = Query(""),
    price_min:    str = Query(""),
    price_max:    str = Query(""),
    robust:       bool = Query(False),
):
    """Return cached top sequences for the given params."""
    cache_key = _seq_cache_key(universe, tf, seq_len, mode, min_count, nasdaq_batch,
                               years, months, rsi_min, rsi_max, l_sig, price_min, price_max,
                               "1" if robust else "")
    with _seq_state_lock:
        completed = dict(_seq_results.get(cache_key) or {})
    if not completed:
        return {"status": "not_run", "results": [], "total_sequences": 0,
                "cache_key": cache_key}
    results = list(completed.get("results") or [])

    sort_keys = {
        "win_rate":     lambda x: (-(x.get("win_rate")     or 0), -(x.get("count") or 0)),
        "count":        lambda x: (-(x.get("count")        or 0), -(x.get("win_rate") or 0)),
        "ticker_count": lambda x: (-(x.get("ticker_count") or 0), -(x.get("win_rate") or 0)),
        "score":        lambda x: (-(x.get("score")        or 0), -(x.get("count") or 0)),
        # Multi-horizon win-rate / avg-return sort options
        "win_rate_3d":  lambda x: (-(x.get("win_rate_3d")  or 0), -(x.get("count") or 0)),
        "win_rate_5d":  lambda x: (-(x.get("win_rate_5d")  or 0), -(x.get("count") or 0)),
        "win_rate_9d":  lambda x: (-(x.get("win_rate_9d")  or 0), -(x.get("count") or 0)),
        "avg_ret_1d":   lambda x: (-(x.get("avg_ret_1d")   or 0), -(x.get("count") or 0)),
        "avg_ret_3d":   lambda x: (-(x.get("avg_ret_3d")   or 0), -(x.get("count") or 0)),
        "avg_ret_5d":   lambda x: (-(x.get("avg_ret_5d")   or 0), -(x.get("count") or 0)),
        "avg_ret_9d":   lambda x: (-(x.get("avg_ret_9d")   or 0), -(x.get("count") or 0)),
        # 2022-aware cross-period stability: robust rows first (by robust_score),
        # then the bear-survivors, then n. Non-robust rows sink.
        "robust":       lambda x: (not x.get("is_robust"), -(x.get("robust_score") or 0),
                                   not x.get("bear_ok"), -(x.get("count") or 0)),
    }
    # when sorting by robustness, drop rows that failed the verdict entirely
    if sort_by == "robust":
        results = [x for x in results if x.get("is_robust")]
    results.sort(key=sort_keys.get(sort_by, sort_keys["score"]))

    return {
        "status":          completed.get("status") or "unknown",
        "cache_key":       cache_key,
        "completed_at":    completed.get("completed_at"),
        "results":         results[:limit],
        "total_sequences": len(results),
        "tickers_total":   int(completed.get("tickers_total") or 0),
        "stat_path":       completed.get("stat_path"),
        "tried_paths":     completed.get("tried_paths") or [],
        "error":           completed.get("error"),
        "params":          completed.get("params") or {},
    }


@app.get("/api/debug/compare-ultra-superchart")
def api_debug_compare_ultra_superchart(symbol: str, tf: str = "1d"):
    """
    Debug endpoint: compare the two pipelines side-by-side for a single symbol.

    Returns per-pipeline: bar count, last bar date, data source, key signal values,
    and turbo_score. Also returns a diff dict highlighting any mismatches.

    This endpoint is READ-ONLY and never modifies any scan state.
    """
    import traceback
    from data import fetch_ohlcv
    from signal_engine import compute_signals
    from wlnbb_engine import compute_wlnbb
    from canonical_scoring_engine import compute_canonical_score

    ticker = symbol.upper().strip()
    report: dict = {"symbol": ticker, "tf": tf, "pipelines": {}, "diff": {}}

    # ── Helper: compute last-bar signals from a DataFrame ─────────────────
    def _analyze_df(df, label: str, source: str) -> dict:
        try:
            sig_df = compute_signals(df)
        except Exception:
            sig_df = None
        try:
            wlnbb_df = compute_wlnbb(df)
        except Exception:
            wlnbb_df = None

        last_sig = sig_df.iloc[-1] if sig_df is not None and not sig_df.empty else {}
        last_w   = wlnbb_df.iloc[-1] if wlnbb_df is not None and not wlnbb_df.empty else {}

        tz_name = str(last_sig.get("sig_name", "")) if last_sig.get("is_bull") else ""
        l_sigs = []
        for col, lbl in [("L34","L34"),("L43","L43"),("L64","L64"),("L22","L22"),
                          ("FRI34","FRI34"),("FRI43","FRI43"),
                          ("BO_UP","BO↑"),("BX_UP","BX↑"),("BE_UP","BE↑"),
                          ("BLUE","BL"),("CCI_READY","CCI")]:
            if bool(last_w.get(col)):
                l_sigs.append(lbl)

        sig_row = {
            "tz_bull": bool(last_sig.get("is_bull")),
            "tz_sig":  tz_name,
            "conso_2809": bool(last_w.get("conso_2809") if hasattr(last_w,"get") else False),
            "bf_buy":  False,
            "rocket":  False,
            "bo_up":   bool(last_w.get("BO_UP")),
            "bx_up":   bool(last_w.get("BX_UP")),
            "be_up":   bool(last_w.get("BE_UP")),
            "l34":     bool(last_w.get("L34")),
            "fri34":   bool(last_w.get("FRI34")),
        }
        try:
            from combo_engine import compute_combo as _cc
            combo_df = _cc(df)
            if not combo_df.empty:
                lc = combo_df.iloc[-1]
                sig_row["conso_2809"] = bool(lc.get("conso_2809"))
                sig_row["rocket"]     = bool(lc.get("rocket"))
                sig_row["bf_buy"]     = bool(lc.get("buy_2809"))
        except Exception:
            pass

        try:
            canon = compute_canonical_score(sig_row)
            turbo_score = canon.get("turbo_score", 0)
        except Exception:
            turbo_score = None

        last_idx = df.index[-1]
        last_date = str(last_idx)[:10] if hasattr(last_idx, "__str__") else ""

        return {
            "label":       label,
            "source":      source,
            "bar_count":   len(df),
            "last_bar":    last_date,
            "first_bar":   str(df.index[0])[:10],
            "tz_signal":   tz_name or None,
            "l_signals":   l_sigs,
            "vol_bucket":  str(last_w.get("vol_bucket", "")) if hasattr(last_w,"get") else "",
            "turbo_score": turbo_score,
        }

    # ── Pipeline A: Superchart (yfinance, 150-bar default) ────────────────
    try:
        df_sc = fetch_ohlcv(ticker, interval=tf, bars=150)
        report["pipelines"]["superchart"] = _analyze_df(df_sc, "superchart", "yfinance")
    except Exception as exc:
        report["pipelines"]["superchart"] = {"error": str(exc)}

    # ── Pipeline B: Turbo-equivalent (Polygon → yfinance, 180-day window) ─
    try:
        df_turbo = None
        turbo_source = "yfinance"
        try:
            from data_polygon import fetch_bars, polygon_available
            if polygon_available():
                days = 400 if tf in ("1wk","1w") else 180 if tf == "1d" else 90
                df_turbo = fetch_bars(ticker, interval=tf, days=days)
                turbo_source = "polygon"
        except Exception:
            pass
        if df_turbo is None or df_turbo.empty:
            import yfinance as yf
            period = "5y" if tf in ("1wk","1w") else "180d" if tf == "1d" else "60d"
            raw = yf.Ticker(ticker).history(period=period, interval=tf, auto_adjust=True)
            raw.columns = [str(c).lower() for c in raw.columns]
            df_turbo = raw[["open","high","low","close","volume"]].dropna()
            turbo_source = "yfinance"
        report["pipelines"]["turbo"] = _analyze_df(df_turbo, "turbo", turbo_source)
    except Exception as exc:
        report["pipelines"]["turbo"] = {"error": str(exc), "traceback": traceback.format_exc()}

    # ── Diff ──────────────────────────────────────────────────────────────
    sc = report["pipelines"].get("superchart", {})
    tu = report["pipelines"].get("turbo", {})
    diff = {}
    if "error" not in sc and "error" not in tu:
        if sc.get("last_bar") != tu.get("last_bar"):
            diff["last_bar"] = {"superchart": sc["last_bar"], "turbo": tu["last_bar"],
                                "note": "Different latest bar — partial-day trim mismatch or source lag"}
        if sc.get("source") != tu.get("source"):
            diff["data_source"] = {"superchart": sc["source"], "turbo": tu["source"],
                                   "note": "Different OHLCV source — adjusted prices may differ"}
        sc_bars, tu_bars = sc.get("bar_count",0), tu.get("bar_count",0)
        if abs(sc_bars - tu_bars) > 5:
            diff["bar_count"] = {"superchart": sc_bars, "turbo": tu_bars,
                                 "note": "Different lookback windows — rolling indicators will diverge"}
        if sc.get("tz_signal") != tu.get("tz_signal"):
            diff["tz_signal"] = {"superchart": sc.get("tz_signal"), "turbo": tu.get("tz_signal"),
                                 "note": "T/Z signal differs on last bar"}
        sc_l = set(sc.get("l_signals", []))
        tu_l = set(tu.get("l_signals", []))
        if sc_l != tu_l:
            diff["l_signals"] = {
                "superchart_only": sorted(sc_l - tu_l),
                "turbo_only":      sorted(tu_l - sc_l),
                "note": "L/structure signals differ — likely due to bar-count or source mismatch",
            }
        sc_s = sc.get("turbo_score")
        tu_s = tu.get("turbo_score")
        if sc_s is not None and tu_s is not None and abs((sc_s or 0) - (tu_s or 0)) > 2:
            diff["turbo_score"] = {"superchart": sc_s, "turbo": tu_s,
                                   "delta": round((sc_s or 0) - (tu_s or 0), 1)}
    report["diff"] = diff
    report["mismatch_count"] = len(diff)
    report["root_causes"] = [v["note"] for v in diff.values() if isinstance(v, dict) and "note" in v]
    return report



# ---------------------------------------------------------------------------
# Combined regenerate-and-audit endpoint — one-click full pipeline
# ---------------------------------------------------------------------------

@app.post("/api/regenerate-and-audit")
def api_regenerate_and_audit(
    background_tasks: BackgroundTasks,
    universe: str = "sp500",
    tf: str = "1d",
    bars: int = 500,
    nasdaq_batch: str = "",
):
    """
    Trigger stock_stat regeneration → replay ZIP regeneration → audit, in sequence.
    Returns immediately with a job_id; poll GET /api/regenerate-and-audit/status
    until done=true, then GET /api/artifact-audit for the result.
    Reuses the existing _run_tz_wlnbb_stock_stat and _run_tz_wlnbb_replay.
    """
    global _tz_wlnbb_state
    if _tz_wlnbb_state.get("running"):
        raise HTTPException(status_code=409, detail="Stock-stat job already running")
    background_tasks.add_task(
        _run_regen_audit_chain, universe, tf, bars, nasdaq_batch,
    )
    return {
        "status": "started",
        "steps": ["generate_stock_stat", "generate_replay_zip", "artifact_audit"],
        "poll_url": "/api/regenerate-and-audit/status",
        "audit_url": f"/api/artifact-audit?universe={universe}&tf={tf}&nasdaq_batch={nasdaq_batch}",
    }


_regen_audit_state: dict = {"running": False, "done": False, "step": None,
                            "error": None, "audit": None}


@app.get("/api/regenerate-and-audit/status")
def api_regenerate_and_audit_status():
    return _regen_audit_state


def _run_regen_audit_chain(universe: str, tf: str, bars: int, nasdaq_batch: str):
    global _regen_audit_state
    _regen_audit_state = {
        "running": True, "done": False, "step": "generate_stock_stat",
        "error": None, "audit": None,
    }
    try:
        _run_tz_wlnbb_stock_stat(universe, tf, bars, nasdaq_batch)
        if _tz_wlnbb_state.get("error"):
            _regen_audit_state["error"] = f"stock_stat: {_tz_wlnbb_state['error']}"
            return
        _regen_audit_state["step"] = "generate_replay_zip"
        _run_tz_wlnbb_replay(universe, tf, nasdaq_batch)
        if _tz_replay_state.get("error"):
            _regen_audit_state["error"] = f"replay: {_tz_replay_state['error']}"
            return
        _regen_audit_state["step"] = "artifact_audit"
        _regen_audit_state["audit"] = api_artifact_audit(
            universe=universe, tf=tf, nasdaq_batch=nasdaq_batch,
        )
    except Exception as e:
        _regen_audit_state["error"] = str(e)
        log.exception("regenerate-and-audit chain failed")
    finally:
        _regen_audit_state["running"] = False
        _regen_audit_state["done"] = True


# ---------------------------------------------------------------------------
# Artifact audit endpoint — reports post-regeneration sanity metrics
# ---------------------------------------------------------------------------

@app.get("/api/artifact-audit")
def api_artifact_audit(
    universe: str = "sp500",
    tf: str = "1d",
    nasdaq_batch: str = "",
):
    """
    Read the on-disk stock_stat CSV and most recent replay ZIP and report:
      - stock_stat version distribution
      - latest row count / scan_as_of_date / stale_dropped count
      - WATCH_HIGH:GATES_PASS count (should be 0 after fix)
      - bad GATES_PASS count (non-GO rows that just say GATES_PASS)
      - pivot output file count in replay ZIP
    """
    import csv as _csv
    import zipfile as _zf
    import glob as _glob

    stat_path = _tz_batch_stat_path(universe, tf, nasdaq_batch)
    if not os.path.exists(stat_path):
        stat_path = f"stock_stat_tz_wlnbb_{universe}_{tf}.csv"
    if not os.path.exists(stat_path):
        stat_path = f"stock_stat_tz_wlnbb_{tf}.csv"

    audit: dict = {
        "universe": universe, "tf": tf, "nasdaq_batch": nasdaq_batch or None,
        "stock_stat_path": stat_path,
        "stock_stat_exists": os.path.exists(stat_path),
    }

    # ── Stock-stat version + stale audit ──────────────────────────────────────
    if os.path.exists(stat_path):
        from tz_intelligence.scanner import run_intelligence_scan, _count_trading_days_between
        version_counts: dict = {}
        all_rows: list = []
        latest_dates: list = []
        with open(stat_path, newline="", encoding="utf-8") as f:
            for row in _csv.DictReader(f):
                all_rows.append(row)
                v = row.get("tz_wlnbb_version") or "(empty)"
                version_counts[v] = version_counts.get(v, 0) + 1
        audit["stock_stat_total_rows"] = len(all_rows)
        audit["stock_stat_versions"] = version_counts

        # Find scan_as_of_date and stale rows
        by_ticker: dict = {}
        for row in all_rows:
            tk = row.get("ticker", "")
            if not tk:
                continue
            dt = row.get("bar_datetime") or row.get("date", "")
            if tk not in by_ticker or dt > by_ticker[tk]:
                by_ticker[tk] = dt
        latest_date_vals = [d for d in by_ticker.values() if d]
        scan_as_of = max(latest_date_vals) if latest_date_vals else ""
        stale_count = sum(
            1 for dt in by_ticker.values()
            if dt and scan_as_of and _count_trading_days_between(dt, scan_as_of) > 2
        )
        audit["scan_as_of_date"] = scan_as_of
        audit["latest_ticker_count"] = len(by_ticker)
        audit["stale_dropped_count"] = stale_count
    else:
        audit["stock_stat_total_rows"] = 0
        audit["stock_stat_versions"] = {}
        audit["scan_as_of_date"] = None
        audit["stale_dropped_count"] = 0

    # ── Latest scan WATCH_HIGH:GATES_PASS + bad GATES_PASS ────────────────────
    try:
        scan_result = run_intelligence_scan(
            universe=universe, tf=tf, nasdaq_batch=nasdaq_batch,
            scan_mode="latest", limit=10000,
        )
        results = scan_result.get("results", [])
        wh_gates_pass = sum(
            1 for r in results
            if str(r.get("final_reason", "")).startswith("WATCH_HIGH:GATES_PASS")
        )
        bad_gates_pass = sum(
            1 for r in results
            if str(r.get("final_reason", "")) == "GATES_PASS"
            and str(r.get("final_action", "")) not in ("GO",)
        )
        audit["latest_scan_row_count"] = len(results)
        audit["watch_high_gates_pass_count"] = wh_gates_pass
        audit["bad_gates_pass_count"] = bad_gates_pass
        audit["stale_dropped_count"] = scan_result.get("debug", {}).get("stale_dropped_count", audit.get("stale_dropped_count", 0))
        audit["scan_as_of_date"] = scan_result.get("scan_as_of_date") or audit.get("scan_as_of_date")
    except Exception as e:
        audit["latest_scan_error"] = str(e)
        audit["watch_high_gates_pass_count"] = "ERROR"
        audit["bad_gates_pass_count"] = "ERROR"

    # ── Replay ZIP pivot_swing file count ─────────────────────────────────────
    replay_path = _tz_batch_replay_path(universe, tf, nasdaq_batch)
    if not os.path.exists(replay_path):
        replay_path = f"replay_tz_wlnbb_{universe}_{tf}_analytics.zip"
    audit["replay_zip_path"] = replay_path
    audit["replay_zip_exists"] = os.path.exists(replay_path)
    pivot_files_in_zip: list = []
    replay_metadata_version = None
    zip_build_marker = None
    if os.path.exists(replay_path):
        try:
            import json as _json
            with _zf.ZipFile(replay_path, "r") as zf:
                names = zf.namelist()
                pivot_files_in_zip = [n for n in names if n.startswith("pivot_swing/")]
                # Read top-level BUILD_MARKER.txt if present
                if "BUILD_MARKER.txt" in names:
                    zip_build_marker = zf.read("BUILD_MARKER.txt").decode("utf-8").splitlines()[0].strip()
                # version lives in tz_wlnbb_config_snapshot.json
                for snap_name in ("tz_wlnbb_config_snapshot.json", "replay_tz_wlnbb_metadata.json"):
                    if snap_name in names:
                        obj = _json.loads(zf.read(snap_name).decode("utf-8"))
                        replay_metadata_version = (
                            obj.get("TZ_WLNBB_ANALYZER_VERSION")
                            or obj.get("source_pine_script")
                            or obj.get("tz_wlnbb_version")
                        )
                        if zip_build_marker is None:
                            zip_build_marker = obj.get("build_marker")
                        if replay_metadata_version:
                            break
        except Exception as e:
            audit["replay_zip_read_error"] = str(e)
    audit["zip_build_marker"] = zip_build_marker
    from analyzers.tz_wlnbb.build_marker import BUILD_MARKER as _ACTIVE_MARKER
    audit["active_code_build_marker"] = _ACTIVE_MARKER
    audit["zip_built_with_active_code"] = (zip_build_marker == _ACTIVE_MARKER)
    audit["pivot_output_file_count"] = len(pivot_files_in_zip)
    audit["pivot_files_in_zip"] = pivot_files_in_zip
    audit["replay_metadata_version"] = replay_metadata_version

    # ── Pass/fail summary ─────────────────────────────────────────────────────
    checks = {
        "stock_stat_version_correct": all(
            "260521" in str(v) for v in audit.get("stock_stat_versions", {}) if v
        ) if audit.get("stock_stat_versions") else None,
        "replay_version_correct": (
            "260521" in str(replay_metadata_version)
            if replay_metadata_version else None
        ),
        "stale_rows_zero": audit.get("stale_dropped_count") == 0,
        "watch_high_gates_pass_zero": audit.get("watch_high_gates_pass_count") == 0,
        "bad_gates_pass_zero": audit.get("bad_gates_pass_count") == 0,
        "pivot_files_present": audit.get("pivot_output_file_count", 0) == 17,
        "zip_built_with_active_code": audit.get("zip_built_with_active_code", False),
    }
    audit["checks"] = checks
    audit["all_checks_pass"] = all(v for v in checks.values() if v is not None)

    return audit


# ---------------------------------------------------------------------------
# Pivot Swing Character Analytics Engine endpoints
# ---------------------------------------------------------------------------

_pivot_swing_state = {
    "running": False, "done": 0, "total": 0, "output_dir": None, "error": None,
    "files": [],
}

_PROJECT_ROOT = os.path.realpath(os.path.join(os.path.dirname(__file__), ".."))


def _inside_project(p: str) -> bool:
    rp = os.path.realpath(p)
    return rp == _PROJECT_ROOT or rp.startswith(_PROJECT_ROOT + os.sep)


@app.post("/api/pivot-swing/run")
def api_pivot_swing_run(
    background_tasks: BackgroundTasks,
    csv_dir: str = "",
    csv_file: str = "",
    output_dir: str = "",
    pivot_left: int = 3,
    pivot_right: int = 3,
    min_swing_pct: float = 3.0,
    min_swing_bars: int = 2,
):
    """
    Run the Pivot Swing Character Analytics Engine.

    Supply either csv_dir (process all stock_stat_tz_wlnbb_*.csv files in that dir)
    or csv_file (single file path). output_dir defaults to <csv_dir>/pivot_analytics
    or /tmp/pivot_analytics.
    """
    global _pivot_swing_state
    if _pivot_swing_state.get("running"):
        raise HTTPException(status_code=409, detail="Already running")
    if not csv_dir and not csv_file:
        # Default: look for stock-stat CSVs in backend dir
        csv_dir = os.path.dirname(__file__)
    if not output_dir:
        base = csv_dir or os.path.dirname(csv_file)
        output_dir = os.path.join(base, "pivot_analytics")
    # Inputs and output must stay inside the project folder (no ~/.ssh, no /etc).
    for _p in (csv_dir, csv_file, output_dir):
        if _p and not _inside_project(_p):
            raise HTTPException(status_code=400, detail="path outside the project folder")
    background_tasks.add_task(
        _run_pivot_swing_bg, csv_dir, csv_file, output_dir,
        pivot_left, pivot_right, min_swing_pct, min_swing_bars,
    )
    return {"status": "started", "output_dir": output_dir}


@app.get("/api/pivot-swing/status")
def api_pivot_swing_status():
    return _pivot_swing_state


@app.get("/api/pivot-swing/results")
def api_pivot_swing_results():
    return {"files": _pivot_swing_state.get("files", []), "output_dir": _pivot_swing_state.get("output_dir")}


@app.get("/api/pivot-swing/download/{filename}")
def api_pivot_swing_download(filename: str):
    from fastapi.responses import FileResponse
    # Serve only a file the last run itself produced, from its own output dir. The old
    # code joined the name onto output_dir (None → CWD = backend/), so any web page could
    # read backend/.env or, after pointing output_dir somewhere, any file on the disk.
    out_dir = _pivot_swing_state.get("output_dir") or ""
    if (not out_dir or filename != os.path.basename(filename)
            or filename not in (_pivot_swing_state.get("files") or [])):
        raise HTTPException(status_code=404, detail="File not found")
    root = os.path.realpath(out_dir)
    path = os.path.realpath(os.path.join(root, filename))
    if os.path.dirname(path) != root or not os.path.isfile(path):
        raise HTTPException(status_code=404, detail="File not found")
    return FileResponse(path, filename=filename)


@app.post("/api/pivot-swing/analyze-csv")
async def api_pivot_swing_analyze_csv(
    ticker: str = "",
    pivot_left: int = 3,
    pivot_right: int = 3,
    min_swing_pct: float = 3.0,
    min_swing_bars: int = 2,
):
    """
    Accept an uploaded stock_stat_tz_wlnbb CSV and return pivot analytics inline.
    Returns a JSON summary (pivot count, swing count, top signals at pivot zones).
    """
    import tempfile
    from analyzers.pivot_swing.pivot_analytics import run_pivot_analytics


def _run_pivot_swing_bg(
    csv_dir: str,
    csv_file: str,
    output_dir: str,
    pivot_left: int,
    pivot_right: int,
    min_swing_pct: float,
    min_swing_bars: int,
):
    global _pivot_swing_state
    import glob as _glob
    from analyzers.pivot_swing.pivot_analytics import run_pivot_analytics

    _pivot_swing_state = {
        "running": True, "done": 0, "total": 0, "output_dir": output_dir,
        "error": None, "files": [],
    }
    try:
        if csv_file:
            csv_files = [csv_file]
        else:
            csv_files = sorted(_glob.glob(os.path.join(csv_dir, "stock_stat_tz_wlnbb_*.csv")))
        _pivot_swing_state["total"] = len(csv_files)
        # Aggregated run: all CSVs combine into a single output set.
        out = run_pivot_analytics(
            csv_paths=csv_files,
            output_dir=output_dir,
            pivot_left=pivot_left,
            pivot_right=pivot_right,
            min_swing_return_pct=min_swing_pct,
            min_swing_bars=min_swing_bars,
        )
        _pivot_swing_state["done"] = len(csv_files)
        _pivot_swing_state["files"] = sorted(out.keys())
    except Exception as e:
        _pivot_swing_state["error"] = str(e)
    finally:
        _pivot_swing_state["running"] = False


# ── Pre-market cache endpoint ─────────────────────────────────────────────────
@app.get("/api/premarket")
def api_premarket(tickers: str = Query("", description="Comma-separated ticker list")):
    """Return pre-market price and % change for given tickers (TTL 15 min).

    Response: { "data": { "AAPL": { pm_price, pm_chg_pct, pm_vol, prev_close }, ... }, "session": "pre|regular|post|closed" }
    While the market is closed (20:05 ET → 04:00 ET, weekends) a snapshot fetched after the close is served from cache.
    """
    ticker_list = [t.strip().upper() for t in tickers.split(",") if t.strip()]
    if not ticker_list:
        return {"data": {}, "count": 0}
    try:
        from premarket_cache import get_premarket, ext_session
        data = get_premarket(ticker_list)
        # session: pre | regular | post | closed — the Ultra PM% column reads "AH%" (after-hours) in post / closed
        return {"data": data, "count": len(data), "session": ext_session()}
    except Exception as exc:
        log.warning("api_premarket error: %s", exc)
        return {"data": {}, "count": 0, "error": str(exc)}


_static = os.path.join(os.path.dirname(__file__), "static")


class _SpaStatic(StaticFiles):
    """Static files, with index.html always revalidated.

    Vite fingerprints every bundle (index-BmUz-Pab.js), so the ASSETS are safe to cache
    forever — a new build is a new filename. index.html is the opposite: same URL, and the
    only thing that names the new bundle. Served without a Cache-Control header it falls
    under heuristic caching, and a browser can keep serving an old index.html that points
    at an old bundle. The symptom is a frontend fix that is deployed, verified, and still
    absent for the person looking at it — with no error anywhere and a version chip that is
    hardcoded and therefore reassuring.

    no-cache does not mean "do not store"; the ETag still saves the transfer on a 304. It
    means "ask first", which is exactly right for the one file that must never be stale.
    """

    async def get_response(self, path, scope):
        resp = await super().get_response(path, scope)
        if path in ("", ".", "/", "index.html") or path.endswith("/index.html"):
            resp.headers["Cache-Control"] = "no-cache, must-revalidate"
        elif path.startswith("assets/"):
            resp.headers["Cache-Control"] = "public, max-age=31536000, immutable"
        return resp


if os.path.isdir(_static):
    app.mount("/", _SpaStatic(directory=_static, html=True), name="static")