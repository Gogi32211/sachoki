"""
premarket_cache.py — lightweight pre-market price/change cache for Ultra scan.

Fetches pre-market data from Massive snapshot API in batches of 100.
Cache TTL: 15 minutes. Thread-safe via a Lock.

Endpoint exposed by main.py: GET /api/premarket?tickers=A,B,C,...
"""
from __future__ import annotations

import os
import time
import logging
import threading
from datetime import datetime, time as _dtime
from typing import Optional

import re
import requests

log = logging.getLogger(__name__)

# requests exceptions stringify the full request URL, which includes
# `apiKey=<secret>` — redact it before it can reach any log / traceback.
_APIKEY_RE = re.compile(r"(apiKey=)[^&\s'\")]+", re.IGNORECASE)


def _scrub(text: object) -> str:
    return _APIKEY_RE.sub(r"\1<redacted>", str(text))

try:
    from zoneinfo import ZoneInfo
    _ET = ZoneInfo("America/New_York")
except Exception:
    _ET = None


def _regular_session_open() -> bool:
    """True only during the US regular session (Mon–Fri 9:30–16:00 ET).

    RT% (todaysChangePerc / day.c) is meaningful only while today's regular
    session is live. Pre-market / overnight, Massive's snapshot still carries the
    PREVIOUS session in `day`, so RT% would show stale yesterday data — hide it.
    (Holidays aren't handled; on a holiday RT% just stays ~flat, harmless.)"""
    if _ET is None:
        return True  # no tz info → don't gate (fail open)
    now = datetime.now(_ET)
    if now.weekday() >= 5:          # Sat/Sun
        return False
    return _dtime(9, 30) <= now.time() <= _dtime(16, 0)

def ext_session() -> str:
    """'pre' (Mon–Fri 04:00–09:30 ET) · 'regular' (09:30–16:00) · 'post' (16:00–20:00) · 'closed' (nights + weekends).
    Holidays are not handled (they read as a normal weekday: the TTL refresh just finds no new prints)."""
    if _ET is None:
        return "regular"
    now = datetime.now(_ET)
    if now.weekday() >= 5:
        return "closed"
    t = now.time()
    if _dtime(4, 0) <= t < _dtime(9, 30):
        return "pre"
    if _dtime(9, 30) <= t <= _dtime(16, 0):
        return "regular"
    if _dtime(16, 0) < t < _dtime(20, 0):
        return "post"
    return "closed"


def _closed_since() -> Optional[float]:
    """While the market is closed: unix time of the last extended-hours end (most recent weekday 20:05 ET — 5 min
    for the last after-hours prints to land). A snapshot fetched after it cannot change until 04:00 ET, so it stays
    fresh all night / all weekend (2026-12-12: the Ultra tab's 15-min poll re-fetched every ticker from Massive
    on a Saturday — 1,896 refreshes, ~3,000 vendor calls since the backend start, none with new data).
    None while any session (pre / regular / post) is live → the normal 15-min TTL applies."""
    if _ET is None or ext_session() != "closed":
        return None
    from datetime import timedelta
    now = datetime.now(_ET)
    if now.weekday() < 5 and _dtime(20, 0) <= now.time() < _dtime(20, 5):
        return None   # last after-hours prints still landing → keep the TTL until 20:05
    d = now
    for _ in range(8):
        if d.weekday() < 5:
            mark = d.replace(hour=20, minute=5, second=0, microsecond=0)
            if mark <= now:
                return mark.timestamp()
        d = d - timedelta(days=1)
    return None


_CACHE_TTL   = 900   # 15 minutes
_BATCH_SIZE  = 100   # Massive snapshot allows up to ~300; 100 is safe
_REQUEST_TIMEOUT = (5, 20)

# ── Cache state ──────────────────────────────────────────────────────────────
_lock:        threading.Lock = threading.Lock()
_refresh_lock: threading.Lock = threading.Lock()   # single-flight for the vendor refresh (see get_premarket)
_data:        dict[str, dict] = {}   # ticker → {pm_price, pm_chg_pct, fetched_at}
_fetched_at:  dict[str, float] = {}  # ticker → unix timestamp of last successful fetch

# ── Helpers ──────────────────────────────────────────────────────────────────

def _api_key() -> str:
    from secrets_env import massive_key
    return massive_key()


def _base_url() -> str:
    try:
        from data_polygon import _BASE
        return _BASE
    except Exception:
        return "https://api.massive.com"


def _fetch_batch(tickers: list[str]) -> dict[str, dict]:
    """Fetch snapshot for up to _BATCH_SIZE tickers. Returns map of ticker → raw snapshot."""
    key = _api_key()
    if not key or not tickers:
        return {}

    base = _base_url()
    result: dict[str, dict] = {}
    try:
        r = requests.get(
            f"{base}/v2/snapshot/locale/us/markets/stocks/tickers",
            params={"tickers": ",".join(tickers), "apiKey": key},
            timeout=_REQUEST_TIMEOUT,
        )
        if r.status_code == 200:
            for item in r.json().get("tickers", []):
                sym = (item.get("ticker") or "").upper()
                if sym:
                    result[sym] = item
        else:
            log.warning("premarket_cache: snapshot batch HTTP %s", r.status_code)
    except Exception as exc:
        log.warning("premarket_cache: batch fetch error: %s", _scrub(exc))
    return result


def _parse_snapshot(snap: dict) -> dict:
    """Extract pre-market price and change% from a Massive snapshot item.

    Massive API does not expose a dedicated preMarket field.
    Strategy:
      1. day.c — regular session close (populated after 9:30 AM ET open)
      2. min.c — last minute-bar close (during pre-market this IS the PM price)
    We use min.c as pre-market price when day.c is absent/zero (session not open yet).
    """
    prev_day  = snap.get("prevDay") or {}
    day       = snap.get("day")     or {}
    minute    = snap.get("min")     or {}

    def _f(x):
        try:
            return float(x)
        except (TypeError, ValueError):
            return None
    prev_c = _f(prev_day.get("c"))
    day_c  = _f(day.get("c"))      # live regular-session price; 0/None before open
    min_c  = _f(minute.get("c"))   # last trade — updates in pre/post market too
    min_vol = minute.get("v")
    # Massive returns min.c = 0 (not null) when there are no extended-hours trades
    # yet (e.g. before pre-market really starts). Treat 0/negative as "no price"
    # so PM% renders as "—" rather than a bogus -100% ((0 - prev)/prev).
    if min_c is not None and min_c <= 0:
        min_c = None
    day_open = bool(day_c and day_c > 0)

    # Last COMPLETED regular-session close. Massive rolls `day` at the open, so
    # before that the prior close may sit in day.c (stale) OR — once rolled —
    # in prevDay.c. Either way this is the correct pre/post-market baseline.
    last_close = day_c if day_open else prev_c

    # ── PM% — extended-hours (pre/post-market) move vs last completed close ─────
    # min.c is the last trade (pre-market price when session is closed). Shown
    # only OUTSIDE the regular session (gated in get_premarket).
    pm_price = min_c
    pm_vol   = int(min_vol) if min_vol else None
    pm_chg_pct: Optional[float] = None
    if min_c is not None and last_close:
        pm_chg_pct = round((min_c - last_close) / last_close * 100, 2)

    # ── RT% — regular-session move (day.c live + todaysChangePerc). Shown only
    # DURING the regular session (gated in get_premarket). ──────────────────────
    rt_price = day_c if day_open else None
    rt_chg_pct: Optional[float] = None
    _tcp = snap.get("todaysChangePerc")
    if _tcp is not None:
        try:
            rt_chg_pct = round(float(_tcp), 2)
        except (TypeError, ValueError):
            rt_chg_pct = None
    if rt_chg_pct is None and rt_price is not None and prev_c:
        rt_chg_pct = round((rt_price - prev_c) / prev_c * 100, 2)

    return {
        "pm_price":    round(pm_price, 4) if pm_price is not None else None,
        "pm_chg_pct":  pm_chg_pct,
        "pm_vol":      pm_vol,
        "prev_close":  round(prev_c, 4) if prev_c is not None else None,
        "rt_price":    round(rt_price, 4) if rt_price is not None else None,
        "rt_chg_pct":  rt_chg_pct,
    }


# ── Public API ───────────────────────────────────────────────────────────────

def get_today_bars(tickers: list[str]) -> dict[str, dict]:
    """Return today's still-forming daily OHLCV bar per ticker, from the Massive
    snapshot `day` object. Used by the hybrid Preview scan.

    Returns {TICKER: {"open","high","low","close","volume"}} for tickers whose
    today regular-session bar is populated. Empty dict if the regular session is
    NOT open (pre/post-market / weekend) — the caller then falls back to the
    plain DB scan. Not cached here (Preview is on-demand); fetched in 100-ticker
    snapshot batches.
    """
    if not tickers or not _regular_session_open():
        return {}

    def _f(x):
        try:
            return float(x)
        except (TypeError, ValueError):
            return None

    syms = [t.upper().strip() for t in tickers if t]
    out: dict[str, dict] = {}
    for i in range(0, len(syms), _BATCH_SIZE):
        chunk = syms[i:i + _BATCH_SIZE]
        raw = _fetch_batch(chunk)
        for sym, item in raw.items():
            day = item.get("day") or {}
            o, h, l, c = _f(day.get("o")), _f(day.get("h")), _f(day.get("l")), _f(day.get("c"))
            v = day.get("v")
            # day.c populated only once the regular session has trades. Skip
            # tickers with no live bar yet (no fabricated zero bars).
            if not (c and c > 0):
                continue
            out[sym] = {
                "open":   o if o else c,
                "high":   h if h else c,
                "low":    l if l else c,
                "close":  c,
                "volume": int(v) if v else 0,
            }
    return out


def get_premarket(tickers: list[str]) -> dict[str, dict]:
    """Return pre-market data for the given tickers.

    Stale entries (> TTL) are refreshed; fresh entries are returned from cache.
    Returns dict keyed by ticker (uppercase). Missing/failed tickers are omitted.
    """
    if not tickers:
        return {}

    tickers_upper = [t.upper() for t in tickers if t]

    # SINGLE-FLIGHT refresh (2026-10-12). The stale set used to be computed outside any lock, so every
    # concurrent caller (3 open tabs × 3 chunks of 200) saw the same stale tickers and each hit the vendor
    # for them before anyone recorded the fetch: 264 /api/premarket calls produced 79 vendor refreshes in
    # ~10 minutes against a 15-minute TTL, each ~1.3 s on a server thread. Now one caller refreshes while
    # the others wait on _refresh_lock and then find the entries fresh.
    with _refresh_lock:
        now = time.time()
        closed_mark = _closed_since()
        with _lock:
            if closed_mark is None:
                stale = [t for t in tickers_upper
                         if now - _fetched_at.get(t, 0) > _CACHE_TTL]
            else:   # market closed: refetch only what was fetched before the last after-hours end
                stale = [t for t in tickers_upper
                         if _fetched_at.get(t, 0) < closed_mark]
        if stale:
            log.info("premarket_cache: refreshing %d stale tickers", len(stale))
            raw_snaps: dict[str, dict] = {}
            for i in range(0, len(stale), _BATCH_SIZE):
                batch = stale[i : i + _BATCH_SIZE]
                raw_snaps.update(_fetch_batch(batch))

            with _lock:
                for ticker in stale:
                    snap = raw_snaps.get(ticker)
                    if snap:
                        _data[ticker]       = _parse_snapshot(snap)
                        _fetched_at[ticker] = now
                    else:
                        # Mark attempted so we don't spam the API for missing tickers
                        _fetched_at[ticker] = now

    with _lock:
        out = {t: dict(_data[t]) for t in tickers_upper if t in _data}
    # Show RT% only during the regular session, PM% only outside it (pre/post
    # market) — they're complementary windows. Avoids RT% showing stale prior-
    # session data pre-market, and surfaces the live pre-market move in PM%.
    if _regular_session_open():
        for v in out.values():
            v["pm_chg_pct"] = None
            v["pm_price"]   = None
    else:
        for v in out.values():
            v["rt_chg_pct"] = None
            v["rt_price"]   = None
    return out
