"""Massive.com data provider — primary metadata + snapshot source.

API key: MASSIVE_API_KEY env var.
Base:    https://api.massive.com  (Polygon-compatible v2/v3 API)

Priority: Massive → yfinance fallback (only if ALLOW_YFINANCE_FALLBACK=1).

Provides:
  get_ticker_info(ticker)   → name, sector, industry, market_cap, logo, description
  get_snapshot(ticker)      → today's price, change %, prev close
  get_snapshot_batch(tickers) → same for multiple tickers in one call
"""
from __future__ import annotations
import logging
import os
import time
from typing import Any, Dict, List, Optional

log = logging.getLogger(__name__)
from secrets_env import massive_key   # noqa: E402 — the one key reader

_BASE        = os.environ.get("MASSIVE_BASE", "https://api.massive.com")
_ALLOW_YF    = os.environ.get("ALLOW_YFINANCE_FALLBACK", "0").strip() in ("1", "true", "True")

_INFO_TTL    = 7 * 86_400   # 7d — company metadata rarely changes (was 24h, in-process only)
_SNAP_TTL    = 60       # 60s  — price snapshot
_NEG_TTL     = 600      # 10 min — a vendor timeout is remembered briefly, never retried in a tight loop

_info_cache: Dict[str, tuple[Dict[str, Any], float]] = {}
_snap_cache: Dict[str, tuple[Dict[str, Any], float]] = {}

# ── RESTART STORM FIX (2026-10-21, user "ki") ────────────────────────────────────────────────────
# The info cache lived only in memory, so every backend restart began with an empty cache and the first
# Superchart/Ultra page fired /api/ticker-info-batch for hundreds of tickers → hundreds of synchronous
# Massive /v3/reference calls (a fresh connection each, 8 per batch, several batches at once), most of
# them ending in ConnectTimeout after 5 s, each failure then falling through to a yfinance call. The
# server's request thread pool was consumed by this for 10-20 minutes after every restart ("loading…",
# bar_signals > 60 s). Now: (1) the cache is PERSISTED to data/ticker_info_cache.json and loaded on first
# use, so a restart re-fetches nothing; (2) all reference calls share one requests.Session and a
# 4-slot semaphore; (3) a transient failure (timeout / connection error) is negative-cached for 10 min
# and does NOT trigger the yfinance fallback — the UI gets a stub instantly and retries later.
import json as _json
import threading as _threading
_DATA_DIR    = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
_INFO_PATH   = os.path.join(_DATA_DIR, "ticker_info_cache.json")
_info_lock   = _threading.Lock()
_info_loaded = False
_info_dirty  = False
_info_last_flush = 0.0
_info_file_mtime = 0.0
_ref_sem     = _threading.Semaphore(4)
_ref_session = None


def _info_load(force: bool = False) -> None:
    """Load the disk cache once; with force=True re-read it when another process (the pre-warm
    script, ticker_info_prewarm.py) has written a newer file — only called on a cache MISS."""
    global _info_loaded, _info_file_mtime
    if _info_loaded and not force:
        return
    with _info_lock:
        if _info_loaded and not force:
            return
        try:
            if os.path.exists(_INFO_PATH):
                mt = os.path.getmtime(_INFO_PATH)
                if force and mt <= _info_file_mtime:
                    return
                _info_file_mtime = mt
                raw = _json.load(open(_INFO_PATH))
                now = time.time()
                for k, (val, ts) in raw.items():
                    if isinstance(val, dict) and val.get("source") in ("massive", "yfinance") and now - ts < _INFO_TTL:
                        _info_cache[k] = (val, ts)
                log.info("ticker-info cache loaded: %d entries from %s", len(_info_cache), _INFO_PATH)
        except Exception as exc:
            log.warning("ticker-info cache load failed (%s) — starting empty", exc)
        _info_loaded = True


def _info_flush(force: bool = False) -> None:
    """Write successful entries to disk — at most every 10 s unless forced (atomic replace)."""
    global _info_dirty, _info_last_flush
    if not _info_dirty or (not force and time.time() - _info_last_flush < 10):
        return
    with _info_lock:
        try:
            keep = {k: v for k, v in _info_cache.items() if v[0].get("source") in ("massive", "yfinance")}
            tmp = _INFO_PATH + ".tmp"
            os.makedirs(_DATA_DIR, exist_ok=True)
            with open(tmp, "w") as f:
                _json.dump(keep, f, separators=(",", ":"))
            os.replace(tmp, _INFO_PATH)
            _info_dirty = False; _info_last_flush = time.time()
        except Exception as exc:
            log.warning("ticker-info cache flush failed: %s", exc)


def _session():
    global _ref_session
    if _ref_session is None:
        import requests
        s = requests.Session()
        from urllib3.util.retry import Retry
        a = requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=8,
                                          max_retries=Retry(total=1, connect=1, read=0, backoff_factor=0.5))
        s.mount("https://", a)
        _ref_session = s
    return _ref_session

# Sentinel cached for tickers the snapshot endpoint returned no data for (delisted,
# halted, not found). Lets the cache "warm" on misses so we don't re-request the
# same dead symbols every call, while keeping them ABSENT from caller result dicts.
_MISS: Dict[str, Any] = {"__miss__": True}


# ── SIC code → GICS-like sector ──────────────────────────────────────────────
# SIC families the original ranges below left unmapped (2026-10-22, sector_map_fill.py): 1,759 of
# 4,956 tickers had sector "" — REITs, medical devices, construction, wholesale trade, advertising,
# royalty trusts — so 🏆RS silently fell back to SPY for them. Applied ONLY where the original ranges
# return "", so no existing mapping changes. Same choices as sector_map_fill.INDUSTRY_TO_SECTOR.
_SIC_GAP = [
    ((6798, 6798), "Real Estate"),
    ((3841, 3845), "Healthcare"), ((3851, 3851), "Healthcare"), ((3821, 3821), "Healthcare"),
    ((5122, 5122), "Healthcare"),
    ((8200, 8299), "Consumer Discretionary"), ((8351, 8351), "Consumer Discretionary"),
    ((7500, 7509), "Consumer Discretionary"), ((1520, 1531), "Consumer Discretionary"),
    ((3940, 3949), "Consumer Discretionary"), ((3910, 3915), "Consumer Discretionary"),
    ((3873, 3873), "Consumer Discretionary"), ((3861, 3861), "Consumer Discretionary"),
    ((5010, 5015), "Consumer Discretionary"), ((5094, 5094), "Consumer Discretionary"),
    ((5130, 5139), "Consumer Discretionary"),
    ((5140, 5159), "Consumer Staples"), ((5180, 5182), "Consumer Staples"), ((5190, 5199), "Consumer Staples"),
    ((3823, 3824), "Technology"), ((3829, 3829), "Technology"), ((5045, 5045), "Technology"),
    ((5065, 5065), "Technology"),
    ((7310, 7319), "Communication Services"), ((7331, 7331), "Communication Services"),
    ((7830, 7841), "Communication Services"),
    ((6792, 6792), "Energy"), ((6795, 6795), "Energy"), ((2990, 2999), "Energy"), ((5170, 5172), "Energy"),
    ((5050, 5052), "Materials"), ((5160, 5169), "Materials"),
    ((6799, 6799), "Financials"),
    ((7361, 7363), "Industrials"), ((1540, 1799), "Industrials"), ((3822, 3822), "Industrials"),
    ((7340, 7359), "Industrials"), ((7320, 7330), "Industrials"), ((8111, 8111), "Industrials"),
    ((3990, 3999), "Industrials"), ((5000, 5099), "Industrials"),
]


def _sic_to_sector(sic: int) -> str:
    """Map SIC code to a broad sector label (original ranges first, then the _SIC_GAP fill)."""
    s = _sic_to_sector_base(sic)
    if s or not sic:
        return s
    for (lo, hi), sec in _SIC_GAP:
        if lo <= sic <= hi:
            return sec
    return ""


def _sic_to_sector_base(sic: int) -> str:
    """Map SIC code to a broad sector label (the original 2026-07 ranges)."""
    if not sic:
        return ""
    # Healthcare
    if 2830 <= sic <= 2836 or 5047 <= sic <= 5047 or 8000 <= sic <= 8099:
        return "Healthcare"
    # Financials
    if 6020 <= sic <= 6199 or 6200 <= sic <= 6299 or 6300 <= sic <= 6411:
        return "Financials"
    if 6700 <= sic <= 6726:
        return "Financials"
    # Real Estate
    if 6500 <= sic <= 6552:
        return "Real Estate"
    # Utilities
    if 4900 <= sic <= 4991:
        return "Utilities"
    # Energy
    if 1311 <= sic <= 1382 or 2900 <= sic <= 2911 or 4610 <= sic <= 4619:
        return "Energy"
    # Communication Services
    if 4800 <= sic <= 4899 or 7810 <= sic <= 7819 or 7900 <= sic <= 7999:
        return "Communication Services"
    # Technology
    if (3570 <= sic <= 3579 or 3670 <= sic <= 3679 or
            3810 <= sic <= 3812 or 7370 <= sic <= 7379):
        return "Technology"
    if 3825 <= sic <= 3827 or 3812 <= sic <= 3812:
        return "Technology"
    # Consumer Staples
    if (2000 <= sic <= 2111 or 2200 <= sic <= 2299 or
            5400 <= sic <= 5499 or 5910 <= sic <= 5912):
        return "Consumer Staples"
    # Consumer Discretionary
    if 5200 <= sic <= 5999 or 7000 <= sic <= 7299 or 7510 <= sic <= 7549:
        return "Consumer Discretionary"
    if 2300 <= sic <= 2399 or 5600 <= sic <= 5699:
        return "Consumer Discretionary"
    # Materials
    if 1000 <= sic <= 1499 or 2400 <= sic <= 2899 or 3000 <= sic <= 3399:
        return "Materials"
    # Industrials
    if 3400 <= sic <= 3569 or 3580 <= sic <= 3669 or 3690 <= sic <= 3809:
        return "Industrials"
    if 4000 <= sic <= 4799 or 7380 <= sic <= 7389 or 8700 <= sic <= 8742:
        return "Industrials"
    return ""


# ── Exchange code → readable name ────────────────────────────────────────────
_EXCHANGE_MAP = {
    "XNAS": "NASDAQ", "XNYS": "NYSE", "XASE": "NYSE American",
    "ARCX": "NYSE Arca", "BATS": "CBOE BZX",
}


# ── Cache helpers ─────────────────────────────────────────────────────────────
def _cget(cache: dict, key: str, ttl: float) -> Optional[Dict]:
    entry = cache.get(key)
    if entry and (time.time() - entry[1]) < ttl:
        return entry[0]
    return None


def _cset(cache: dict, key: str, val: Dict) -> None:
    cache[key] = (val, time.time())


# ── Massive reference fetch ───────────────────────────────────────────────────
def _massive_reference(ticker: str) -> Optional[Dict[str, Any]]:
    """Fetch ticker reference from Massive /v3/reference/tickers/{ticker}."""
    if not massive_key():
        return None
    try:
        url = f"{_BASE}/v3/reference/tickers/{ticker}"
        with _ref_sem:
            r = _session().get(url, params={"apiKey": massive_key()}, timeout=(6, 6))   # vendor TCP connect is often 2-5 s
        if r.status_code != 200:
            log.debug("Massive reference %s → %d", ticker, r.status_code)
            return None
        d = r.json().get("results") or {}
        if not d:
            return None

        sic = int(d.get("sic_code") or 0)
        sector = _sic_to_sector(sic)
        # sic_description is more specific than sector — use as industry
        industry = (d.get("sic_description") or "").title()

        # Branding logo
        branding = d.get("branding") or {}
        logo_url = branding.get("icon_url") or branding.get("logo_url") or ""

        exchange_raw = d.get("primary_exchange", "")
        exchange = _EXCHANGE_MAP.get(exchange_raw, exchange_raw)

        return {
            "ticker":       ticker,
            "name":         d.get("name") or ticker,
            "sector":       sector,
            "industry":     industry,
            "market_cap":   d.get("market_cap"),
            "float_shares": d.get("share_class_shares_outstanding"),
            "total_employees": d.get("total_employees"),
            "list_date":    d.get("list_date", ""),
            "exchange":     exchange,
            "description":  d.get("description", "") or "",
            "logo_url":     logo_url,
            "homepage_url": d.get("homepage_url", "") or "",
            "source":       "massive",
        }
    except Exception as exc:
        # transient (timeout / connection) → the caller negative-caches and skips the yfinance fallback
        log.warning("Massive reference failed for %s: %s", ticker, str(exc)[:120])
        return _TRANSIENT


_TRANSIENT: Dict[str, Any] = {"source": "transient"}


def _yfinance_info(ticker: str) -> Dict[str, Any]:
    """Last-resort yfinance fallback. Returns same schema."""
    stub = {
        "ticker": ticker, "name": ticker, "sector": "", "industry": "",
        "market_cap": None, "float_shares": None, "total_employees": None,
        "list_date": "", "exchange": "", "description": "", "logo_url": "",
        "homepage_url": "", "source": "error",
    }
    if not _ALLOW_YF:
        return stub
    try:
        import yfinance as yf
        info = yf.Ticker(ticker).info or {}
        return {
            **stub,
            "name":         info.get("shortName") or info.get("longName") or ticker,
            "sector":       info.get("sector", "") or "",
            "industry":     info.get("industry", "") or "",
            "market_cap":   info.get("marketCap"),
            "float_shares": info.get("floatShares"),
            "total_employees": info.get("fullTimeEmployees"),
            "exchange":     info.get("exchange", "") or "",
            "description":  info.get("longBusinessSummary", "") or "",
            "source":       "yfinance",
        }
    except Exception as exc:
        log.warning("yfinance info fallback failed for %s: %s", ticker, exc)
        return stub


def get_ticker_info(ticker: str) -> Dict[str, Any]:
    """Metadata: name, sector, industry, market_cap, logo, description.
    Source priority: cache → Massive /v3/reference → yfinance fallback.
    """
    ticker = (ticker or "").upper().strip()
    if not ticker:
        return {"ticker": "", "source": "error"}

    _info_load()
    cached = _cget(_info_cache, ticker, _INFO_TTL)
    if cached is None:
        _info_load(force=True)                     # a newer disk file (pre-warm) may hold it
        cached = _cget(_info_cache, ticker, _INFO_TTL)
    if cached is not None:
        if cached.get("source") != "transient" or (time.time() - _info_cache[ticker][1]) < _NEG_TTL:
            return cached

    ref = _massive_reference(ticker)
    global _info_dirty
    if ref is _TRANSIENT:
        stub = {"ticker": ticker, "name": ticker, "sector": "", "industry": "", "market_cap": None,
                "float_shares": None, "total_employees": None, "list_date": "", "exchange": "",
                "description": "", "logo_url": "", "homepage_url": "", "source": "transient"}
        _cset(_info_cache, ticker, stub)          # negative cache, _NEG_TTL, never persisted
        return stub
    result = ref or _yfinance_info(ticker)
    _cset(_info_cache, ticker, result)
    if result.get("source") in ("massive", "yfinance"):
        _info_dirty = True
        _info_flush()
    return result


# Keep old name as alias for callers that use it
get_ticker_info_massive = get_ticker_info


# ── Snapshot (today's price + change) ────────────────────────────────────────
def get_snapshot(ticker: str) -> Optional[Dict[str, Any]]:
    """Today's market snapshot via Massive.
    Returns: price, change_pct, prev_close, volume, vwap, open, high, low
    """
    ticker = (ticker or "").upper().strip()
    if not ticker or not massive_key():
        return None

    cached = _cget(_snap_cache, ticker, _SNAP_TTL)
    if cached is not None:
        return None if cached is _MISS else cached

    try:
        import requests
        url = f"{_BASE}/v2/snapshot/locale/us/markets/stocks/tickers/{ticker}"
        r = requests.get(url, params={"apiKey": massive_key()}, timeout=5)
        if r.status_code != 200:
            return None
        t = (r.json().get("ticker") or {})
        day = t.get("day") or {}
        prev = t.get("prevDay") or {}

        result = {
            "ticker":     ticker,
            "price":      day.get("c"),
            "open":       day.get("o"),
            "high":       day.get("h"),
            "low":        day.get("l"),
            "volume":     day.get("v"),
            "vwap":       day.get("vw"),
            "change_pct": t.get("todaysChangePerc"),
            "change":     t.get("todaysChange"),
            "prev_close": prev.get("c"),
        }
        _cset(_snap_cache, ticker, result)
        return result
    except Exception as exc:
        log.debug("Massive snapshot failed for %s: %s", ticker, exc)
        return None


def get_snapshot_batch(tickers: List[str]) -> Dict[str, Dict[str, Any]]:
    """Batch snapshot via Massive /v2/snapshot/locale/us/markets/stocks/tickers."""
    tickers = [t.upper().strip() for t in tickers if t]
    if not tickers or not massive_key():
        return {}

    # Check what's already cached
    result: Dict[str, Any] = {}
    need   = []
    for t in tickers:
        cached = _cget(_snap_cache, t, _SNAP_TTL)
        if cached is _MISS:
            continue                       # known miss, still fresh — skip, don't re-request
        if cached is not None:
            result[t] = cached
        else:
            need.append(t)

    if not need:
        return result

    try:
        import requests
        joined = ",".join(need)
        url = f"{_BASE}/v2/snapshot/locale/us/markets/stocks/tickers"
        r = requests.get(url, params={"tickers": joined, "apiKey": massive_key()}, timeout=10)
        if r.status_code == 200:
            for snap in (r.json().get("tickers") or []):
                t    = snap.get("ticker", "")
                day  = snap.get("day") or {}
                prev = snap.get("prevDay") or {}
                entry = {
                    "ticker":     t,
                    "price":      day.get("c"),
                    "open":       day.get("o"),
                    "high":       day.get("h"),
                    "low":        day.get("l"),
                    "volume":     day.get("v"),
                    "vwap":       day.get("vw"),
                    "change_pct": snap.get("todaysChangePerc"),
                    "change":     snap.get("todaysChange"),
                    "prev_close": prev.get("c"),
                }
                _cset(_snap_cache, t, entry)
                result[t] = entry
            # Cache a miss sentinel for anything we asked for but didn't get back,
            # so dead/halted symbols don't trigger a full re-request every call.
            for t in need:
                if t not in result:
                    _cset(_snap_cache, t, _MISS)
    except Exception as exc:
        log.warning("Massive batch snapshot failed: %s", exc)

    return result


def get_ticker_info_batch(tickers: list[str]) -> Dict[str, Dict[str, Any]]:
    """Batch info helper."""
    return {t: get_ticker_info(t) for t in tickers}
