"""🌍 Global markets — every FX pair, metal (XAU/XAG) and crypto pair Massive serves, in one table (user 2026-11-01:
"app shi damimate rom xauusd da msgavs aqciebs vxedavde yvelas").

DATA. One grouped-daily call per market per date (/v2/aggs/grouped/locale/global/market/{fx|crypto}/{date}) returns
every pair at once — ~1130 FX/metal pairs, ~385 crypto pairs. The FX plan allows ~5 calls/min and ~2 years back, so
past dates are cached on disk (a closed day never changes) and only the newest day is re-fetched (TTL 15 min).
Charts are NOT stored: the Superchart fetches C:XAUUSD / X:BTCUSD live through the normal fetch_ohlcv path.

WHAT IT IS NOT. Display only. No engine, edge or research result in this repo was measured on FX/metals/crypto —
the signal rows on those charts are uncalibrated there, and FX "volume" is a tick count, not traded size.
"""
from __future__ import annotations

import json
import os
import threading
import time
from datetime import date, datetime, timedelta, timezone

import requests

HERE = os.path.dirname(os.path.abspath(__file__))
CACHE = os.path.join(HERE, "cache", "global_grouped")
SNAPSHOT = os.path.join(CACHE, "_table.json")
BASE = os.environ.get("MASSIVE_BASE", "https://api.massive.com")
MARKETS = ("fx", "crypto")
N_DAYS = 6                      # newest 6 sessions → 1D and 5D change
TODAY_TTL = 900
METALS = ("XAU", "XAG", "XPT", "XPD")
FX_MAJORS = {"EURUSD", "GBPUSD", "USDJPY", "USDCHF", "AUDUSD", "USDCAD", "NZDUSD"}
_lock = threading.Lock()
_mem: dict = {}


def _key() -> str:
    from secrets_env import massive_key
    return massive_key(required=True)


def _grouped(market: str, d: str) -> list:
    """all pairs for one date; past dates from disk, today re-fetched after TODAY_TTL."""
    os.makedirs(CACHE, exist_ok=True)
    p = os.path.join(CACHE, f"{market}_{d}.json")
    today = datetime.now(timezone.utc).date().isoformat()
    if os.path.exists(p):
        with open(p) as f:
            doc = json.load(f)
        # final only if fetched AFTER the day ended (a file written while d was today is partial / maybe empty)
        if doc.get("fetched", "") > d or time.time() - os.path.getmtime(p) < TODAY_TTL:
            return doc.get("rows", [])
    for i in range(8):
        r = requests.get(f"{BASE}/v2/aggs/grouped/locale/global/market/{market}/{d}",
                         params={"adjusted": "true", "apiKey": _key()}, timeout=40)
        j = r.json() if r.content else {}
        if r.status_code == 429 or "exceeded the maximum requests" in str(j.get("error", "")):
            time.sleep(13)                                           # 5 calls/min plan
            continue
        if j.get("status") == "NOT_AUTHORIZED":
            return []
        res = [{"T": x["T"], "o": x.get("o"), "h": x.get("h"), "l": x.get("l"), "c": x.get("c"), "v": x.get("v"),
                "vw": x.get("vw")} for x in (j.get("results") or [])]
        tmp = p + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"fetched": today, "rows": res}, f)
        os.replace(tmp, p)
        return res
    raise RuntimeError(f"{market} {d}: rate limited")


def _kind(market: str, sym: str) -> str:
    if market == "crypto":
        return "crypto"
    if sym[:3] in METALS:
        return "metal"
    return "fx_major" if sym in FX_MAJORS else "fx"


def _build() -> dict:
    """the slow part (rate-limited network) — only ever run on the background refresher thread."""
    with _lock:
        rows, dates = {}, {}
        for m in MARKETS:
            got, d = [], datetime.now(timezone.utc).date()
            for _ in range(N_DAYS + 6):                              # weekends / holidays are empty
                res = _grouped(m, d.isoformat())
                if res:
                    got.append((d.isoformat(), {x["T"]: x for x in res}))
                if len(got) >= N_DAYS:
                    break
                d -= timedelta(days=1)
            dates[m] = [g[0] for g in got]
            if not got:
                continue
            last_d, last = got[0]
            for tk, x in last.items():
                sym = tk.split(":", 1)[-1]
                c = x.get("c")
                prev = [g[1].get(tk, {}).get("c") for g in got[1:]]

                def chg(k):
                    return round(100 * (c / prev[k - 1] - 1), 2) if c and len(prev) >= k and prev[k - 1] else None
                rows[tk] = {"ticker": tk, "symbol": sym, "kind": _kind(m, sym), "base": sym[:-3], "quote": sym[-3:],
                            "date": last_d, "close": c, "high": x.get("h"), "low": x.get("l"), "chg_1d": chg(1),
                            "chg_5d": chg(min(5, len(prev))) if prev else None,
                            "volume": x.get("v"), "dollar_vol": round(x["v"] * x["vw"]) if m == "crypto" and x.get("v") and x.get("vw") else None}
        out = {"built": datetime.now().strftime("%Y-%m-%d %H:%M"), "dates": dates, "n": len(rows),
               # metals / FX: USD-quoted first (XAUUSD on top); crypto: biggest $ volume first
               "rows": sorted(rows.values(), key=lambda r: (["metal", "fx_major", "crypto", "fx"].index(r["kind"]), r["quote"] != "USD",
                                                            METALS.index(r["symbol"][:3]) if r["kind"] == "metal" else 0,
                                                            -(r["dollar_vol"] or 0), r["symbol"])),
               "note": "display only — no signal or edge in this app was measured on FX/metals/crypto; FX volume = tick count"}
        tmp = SNAPSHOT + ".tmp"
        with open(tmp, "w") as f:
            json.dump(out, f)
        os.replace(tmp, SNAPSHOT)
        _mem["t"] = (time.time(), out)
        _mem.pop("alias", None)                                      # new pairs → rebuild alias map
        return out


def _refresh():
    try:
        _build()
    except Exception as e:                                            # noqa: BLE001
        _mem["err"] = f"{type(e).__name__}: {e}"[:200]
    finally:
        _mem.pop("busy", None)


def table() -> dict:
    """never waits on the network: serves the last table (memory → disk snapshot) and refreshes it in the background
    when older than TODAY_TTL. The very first build (no snapshot yet) answers {"building": true} until it lands."""
    hit = _mem.get("t")
    if hit is None and os.path.exists(SNAPSHOT):
        with open(SNAPSHOT) as f:
            hit = _mem["t"] = (os.path.getmtime(SNAPSHOT), json.load(f))
    stale = hit is None or time.time() - hit[0] > TODAY_TTL
    if stale and not _mem.get("busy"):
        _mem["busy"] = True
        threading.Thread(target=_refresh, daemon=True, name="global-markets-refresh").start()
    if hit is None:
        return {"building": True, "n": 0, "rows": [], "dates": {}, "error": _mem.get("err")}
    return {**hit[1], "refreshing": stale}


def alias(ticker: str) -> str:
    """XAUUSD → C:XAUUSD, BTCUSD → X:BTCUSD when the bare symbol is a known pair (≥6 letters, so no stock clashes)."""
    t = ticker.upper().strip()
    if ":" in t or len(t) < 6 or not t.isalpha():
        return t
    m = _mem.get("alias")
    if m is None:
        m = {}
        try:
            for f in sorted(os.listdir(CACHE)):
                mk = f.split("_", 1)[0]
                if mk in MARKETS and f.endswith(".json") and not f.startswith("_"):
                    with open(os.path.join(CACHE, f)) as fh:
                        for x in json.load(fh).get("rows", []):
                            m.setdefault(x["T"].split(":", 1)[-1], x["T"])
        except Exception:
            pass
        if m:
            _mem["alias"] = m
    return m.get(t, t)


def build_router():
    from fastapi import APIRouter, HTTPException                      # noqa: PLC0415

    router = APIRouter(prefix="/api/global-markets", tags=["global-markets"])

    @router.get("")
    def _table():
        try:
            return table()
        except Exception as e:                                        # noqa: BLE001
            raise HTTPException(502, detail=str(e)[:300])

    return router
