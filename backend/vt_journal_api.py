"""vt_journal_api.py — ⚖️ VT panel + 📒 personal trade journal (2026-12-19, user "ki, gaakete VT paneli da treidebis jurnali").

⚖️ VT = LEVER_VT_V1 rule (seal fc8ab136dab70d14; H1 cap 1.5 WEAK, cap 1.0 = VOLTGT_SPY_V1):
    SPY weight for the next session = min(cap, 16 % / annualised 20-day realised vol of SPY through the last close).
    Cash earns the 13-week T-bill, the levered part pays T-bill + 1 %/yr, 2 bp per unit of turnover.
    Rebalance only when |target − held| > band (default 0.10 ≈ 24 trades / yr in the implementation check).
    SPY = total return (research SPY file 2003-10 + app DB after, ex-dividend cash added; a dividend after the file's
    last ex date (2026-09-18) is missing until the file is refreshed).

📒 Journal = the user's own real trades, stored locally in backend/data/trade_journal.json (git-ignored — never committed).
    Each trade is compared with SPY over the same dates (SPY close on the entry date → exit date, or the last close if open).

Read-only on the app DuckDB. No process-lifetime caches: SPY / prices are cached for 10 minutes only.
"""
from __future__ import annotations

import json
import os
import threading
import time
import uuid
from datetime import date

import numpy as np
import pandas as pd
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

router = APIRouter()

_HERE = os.path.dirname(os.path.abspath(__file__))
_DATA = os.path.join(_HERE, "data")
JOURNAL = os.path.join(_DATA, "trade_journal.json")
VT_STATE = os.path.join(_DATA, "vt_state.json")
TBILL = "/Volumes/QUANT_RESEARCH/source_data/treasury/tbill_13w_daily.parquet"

TARGET, LOOK, COST, BORROW = 0.16, 20, 0.0002, 0.01
_TTL = 600
_cache: dict = {}
_lock = threading.Lock()


# ── data ──────────────────────────────────────────────────────────────────────

def _con():
    import duckdb
    from studio.paths import ANALYTICS_DB
    return duckdb.connect(ANALYTICS_DB, read_only=True)


def _closes(ticker: str) -> pd.Series:
    """daily closes of one ticker from the app DB (deduped per date), cached 10 min."""
    t = ticker.upper().strip()
    hit = _cache.get(t)
    if hit and time.time() - hit[0] < _TTL:
        return hit[1]
    con = _con()
    try:
        df = con.execute("select cast(date as varchar)[:10] d, any_value(close) c from bars "
                         "where ticker = ? group by 1 order by 1", [t]).fetchdf()
    finally:
        con.close()
    s = df.set_index("d").c.astype(float)
    _cache[t] = (time.time(), s)
    return s


def _rf(index) -> pd.Series:
    """daily 13-week T-bill rate on `index` (forward-filled; 4 %/yr if the SSD file is missing)."""
    try:
        t = pd.read_parquet(TBILL).set_index("d").y13
        t.index = t.index.astype(str).str[:10]
        y = t.reindex(t.index.union(index)).sort_index().ffill().reindex(index).fillna(4.0)
    except Exception:
        y = pd.Series(4.0, index=index)
    return (1 + y / 100) ** (1 / 252) - 1


def _asof(s: pd.Series, d: str) -> tuple[str | None, float | None]:
    """last close on or before date d."""
    sub = s[s.index <= d]
    if sub.empty:
        return None, None
    return sub.index[-1], float(sub.iloc[-1])


# ── ⚖️ VT ─────────────────────────────────────────────────────────────────────

SPY_HIST = os.path.join(_HERE, "..", "research_out", "earn_e123_v1", "data", "spy_1d.parquet")   # 2003-09 → 2026-10
SPY_DIV = os.path.join(_HERE, "..", "research_out", "e1_account_v1", "data", "spy_div.parquet")


def _spy_long() -> tuple[pd.Series, pd.Series]:
    """SPY closes 2003 → today (research file stitched to the app DB; identical on 1,322 overlap days) and the
    total-return daily return (ex-dividend cash added on its ex date; dividends after the file's last date are missing)."""
    s = _closes("SPY")
    try:
        h = pd.read_parquet(SPY_HIST)
        h = h.assign(d=h.d.astype(str).str[:10]).set_index("d").close.astype(float)
        s = pd.concat([h[h.index < s.index[0]], s])
    except Exception:
        pass
    div = pd.Series(0.0, index=s.index)
    try:
        dv = pd.read_parquet(SPY_DIV)
        dv["d"] = pd.to_datetime(dv.ex_dividend_date).dt.strftime("%Y-%m-%d")
        g = dv.groupby("d").cash_amount.sum()
        div = g.reindex(s.index).fillna(0.0)
    except Exception:
        pass
    r = (s + div) / s.shift(1) - 1
    return s, r


def _vt_series(cap: float):
    s, r = _spy_long()
    vol = r.rolling(LOOK, min_periods=LOOK).std() * np.sqrt(252)
    w_next = (TARGET / vol).clip(upper=cap)          # decided on the close of t, held on t+1
    return s, r, vol, w_next


def _simulate(s, r, w_next, cap: float, band: float, start: str):
    """equity of the rule with a rebalance band vs SPY (total return), both = 1 on `start` (numpy loop, ~ms)."""
    m = s.index >= start
    dates = list(s.index[m])
    tg = w_next.reindex(s.index).shift(1).to_numpy()[m]      # weight decided on the previous close
    rr = r.fillna(0.0).to_numpy()[m]
    rf = _rf(s.index).to_numpy()[m]
    n = len(dates)
    eq, spy, wts = np.ones(n), np.ones(n), np.zeros(max(n - 1, 0))
    held, trades = None, 0
    for i in range(1, n):
        t = tg[i] if np.isfinite(tg[i]) else 1.0
        if held is None:
            held, cost, trades = t, COST * t, 1
        elif abs(t - held) > band:
            cost, held, trades = COST * abs(t - held), t, trades + 1
        else:
            cost = 0.0
        mr = held * rr[i] + (1 - held) * rf[i] if held <= 1 else held * rr[i] - (held - 1) * (rf[i] + BORROW / 252)
        eq[i] = eq[i - 1] * (1 + mr - cost)
        spy[i] = spy[i - 1] * (1 + rr[i])
        wts[i - 1] = held
    return dates, eq.tolist(), spy.tolist(), wts.tolist(), trades


def _stats(v: list[float], dates: list[str]) -> dict:
    a = np.asarray(v)
    yrs = max((pd.Timestamp(dates[-1]) - pd.Timestamp(dates[0])).days / 365.25, 1e-9)
    rets = np.diff(a) / a[:-1]
    dd = a / np.maximum.accumulate(a) - 1
    return {"total_pct": round((a[-1] - 1) * 100, 1),
            "cagr_pct": round((a[-1] ** (1 / yrs) - 1) * 100, 2),
            "vol_pct": round(float(rets.std() * np.sqrt(252) * 100), 1) if len(rets) > 1 else None,
            "max_dd_pct": round(float(dd.min() * 100), 1)}


def _load(path: str, default):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return default


def _save(path: str, obj) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=1, ensure_ascii=False)
    os.replace(tmp, path)


class VTState(BaseModel):
    capital: float | None = None      # whole account value in $ (SPY + cash)
    spy_shares: float | None = None   # SPY shares held now
    cap: float = 1.0                  # 1.0 = no leverage (VOLTGT), 1.5 = LEVER_VT H1
    band: float = 0.10


@router.get("/api/vt/state")
def vt_get_state():
    return _load(VT_STATE, VTState().model_dump())


@router.post("/api/vt/state")
def vt_set_state(st: VTState):
    if st.cap not in (1.0, 1.5):
        raise HTTPException(400, "cap must be 1.0 or 1.5")
    if not 0.0 <= st.band <= 0.5:
        raise HTTPException(400, "band must be 0..0.5")
    _save(VT_STATE, st.model_dump())
    return vt_today()


@router.get("/api/vt/today")
def vt_today(years: float = 3.0):
    st = VTState(**_load(VT_STATE, {}))
    s, r, vol, w_next = _vt_series(st.cap)
    last_d, close = s.index[-1], float(s.iloc[-1])
    tgt = float(w_next.iloc[-1])
    out = {"as_of": last_d, "spy_close": round(close, 2), "rv20_pct": round(float(vol.iloc[-1]) * 100, 1),
           "target_vol_pct": TARGET * 100, "cap": st.cap, "band": st.band, "target_weight": round(tgt, 3),
           "state": st.model_dump()}
    try:
        out["tbill_pct"] = round(float(pd.read_parquet(TBILL).y13.iloc[-1]), 2)
    except Exception:
        out["tbill_pct"] = None

    # what to do on the next session
    act = {"action": "SET", "text": "შეიყვანე ანგარიშის თანხა და SPY-ის აქციების რაოდენობა"}
    if st.capital and st.capital > 0:
        held_w = (st.spy_shares or 0) * close / st.capital
        tgt_sh = tgt * st.capital / close
        d_sh = tgt_sh - (st.spy_shares or 0)
        act = {"held_weight": round(held_w, 3), "target_shares": round(tgt_sh, 1), "delta_shares": round(d_sh, 1),
               "delta_usd": round(d_sh * close, 0), "borrow_usd": round(max(0.0, tgt - 1) * st.capital, 0)}
        if abs(tgt - held_w) <= st.band:
            act.update(action="HOLD", text=f"არაფერი — სხვაობა {abs(tgt - held_w) * 100:.0f} პპ ≤ ზოლი {st.band * 100:.0f} პპ")
        elif d_sh > 0:
            act.update(action="BUY", text=f"იყიდე ~{d_sh:.0f} SPY (≈ ${d_sh * close:,.0f})")
        else:
            act.update(action="SELL", text=f"გაყიდე ~{-d_sh:.0f} SPY (≈ ${-d_sh * close:,.0f})")
    out["action"] = act

    start = (pd.Timestamp(last_d) - pd.DateOffset(days=int(years * 365.25))).strftime("%Y-%m-%d")
    dates, eq, spy, wts, trades = _simulate(s, r, w_next, st.cap, st.band, max(start, s.index[LOOK + 1]))
    step = max(1, len(dates) // 400)
    out["curve"] = [{"d": dates[i], "vt": round(eq[i], 4), "spy": round(spy[i], 4),
                     "w": round(wts[i - 1], 3) if i > 0 else None} for i in range(0, len(dates), step)]
    if out["curve"][-1]["d"] != dates[-1]:
        out["curve"].append({"d": dates[-1], "vt": round(eq[-1], 4), "spy": round(spy[-1], 4), "w": round(wts[-1], 3)})
    yrs = max((pd.Timestamp(dates[-1]) - pd.Timestamp(dates[0])).days / 365.25, 1e-9)
    out["period"] = {"from": dates[0], "to": dates[-1], "years": round(yrs, 1),
                     "vt": _stats(eq, dates), "spy": _stats(spy, dates),
                     "trades": trades, "trades_per_year": round(trades / yrs, 1),
                     "avg_weight": round(float(np.mean(wts)), 2) if wts else None}
    out["history_w"] = [{"d": d, "w": round(float(w), 3)} for d, w in w_next.dropna().iloc[-60:].items()]
    return out


# ── 📒 journal ────────────────────────────────────────────────────────────────

class Trade(BaseModel):
    ticker: str
    side: str = "long"                # long | short
    entry_date: str
    entry_price: float
    shares: float
    exit_date: str | None = None
    exit_price: float | None = None
    setup: str | None = None          # free tag: why I took it (signal / news / gut)
    note: str | None = None


def _jl() -> list[dict]:
    return _load(JOURNAL, [])


def _enrich(t: dict) -> dict:
    o = dict(t)
    sgn = -1.0 if t.get("side") == "short" else 1.0
    try:
        px = _closes(t["ticker"])
        last_d, last = (px.index[-1], float(px.iloc[-1])) if len(px) else (None, None)
    except Exception:
        last_d, last = None, None
    is_open = not t.get("exit_price")
    exit_px = last if is_open else float(t["exit_price"])
    end_d = (last_d or date.today().isoformat()) if is_open else t["exit_date"]
    o["open"] = is_open
    o["mark_price"] = exit_px
    o["mark_date"] = end_d
    if exit_px:
        ret = sgn * (exit_px / t["entry_price"] - 1)
        o["ret_pct"] = round(ret * 100, 2)
        o["pnl_usd"] = round(sgn * (exit_px - t["entry_price"]) * t["shares"], 2)
        o["cost_usd"] = round(t["entry_price"] * t["shares"], 2)
    try:
        spy = _closes("SPY")
        _, a = _asof(spy, t["entry_date"])
        _, b = _asof(spy, end_d)
        if a and b:
            o["spy_pct"] = round((b / a - 1) * 100, 2)
            if "ret_pct" in o:
                o["excess_pp"] = round(o["ret_pct"] - o["spy_pct"], 2)
                o["excess_usd"] = round(o["pnl_usd"] - o["cost_usd"] * (b / a - 1), 2)
    except Exception:
        pass
    o["days"] = (pd.Timestamp(end_d) - pd.Timestamp(t["entry_date"])).days if end_d else None
    return o


def _summary(rows: list[dict]) -> dict:
    def block(rs):
        rs = [x for x in rs if "ret_pct" in x]
        if not rs:
            return {"n": 0}
        rets = np.array([x["ret_pct"] for x in rs])
        exc = [x["excess_pp"] for x in rs if "excess_pp" in x]
        wins, losses = rets[rets > 0], rets[rets <= 0]
        return {"n": len(rs), "win_pct": round(float((rets > 0).mean() * 100), 0),
                "avg_ret_pct": round(float(rets.mean()), 2), "median_ret_pct": round(float(np.median(rets)), 2),
                "avg_win_pct": round(float(wins.mean()), 2) if len(wins) else None,
                "avg_loss_pct": round(float(losses.mean()), 2) if len(losses) else None,
                "pnl_usd": round(sum(x["pnl_usd"] for x in rs), 0),
                "spy_same_money_usd": round(sum(x["pnl_usd"] - x.get("excess_usd", 0) for x in rs), 0),
                "excess_usd": round(sum(x.get("excess_usd", 0) for x in rs), 0),
                "avg_excess_pp": round(float(np.mean(exc)), 2) if exc else None,
                "beat_spy_pct": round(float(np.mean([e > 0 for e in exc]) * 100), 0) if exc else None}
    return {"closed": block([x for x in rows if not x["open"]]), "open": block([x for x in rows if x["open"]]),
            "all": block(rows)}


@router.get("/api/tradelog")
def journal_list():
    rows = [_enrich(t) for t in _jl()]
    rows.sort(key=lambda x: (not x["open"], x.get("exit_date") or x["entry_date"]), reverse=False)
    rows.sort(key=lambda x: x["open"], reverse=True)
    return {"trades": rows, "summary": _summary(rows)}


def _validate(t: Trade) -> dict:
    d = t.model_dump()
    d["ticker"] = d["ticker"].upper().strip()
    if not d["ticker"] or d["entry_price"] <= 0 or d["shares"] <= 0:
        raise HTTPException(400, "ticker, entry_price > 0 and shares > 0 are required")
    if d["side"] not in ("long", "short"):
        raise HTTPException(400, "side must be long or short")
    for k in ("entry_date", "exit_date"):
        if d.get(k):
            try:
                d[k] = pd.Timestamp(d[k]).strftime("%Y-%m-%d")
            except Exception:
                raise HTTPException(400, f"bad {k}")
    if bool(d.get("exit_price")) != bool(d.get("exit_date")):
        raise HTTPException(400, "exit_price and exit_date go together")
    if d.get("exit_date") and d["exit_date"] < d["entry_date"]:
        raise HTTPException(400, "exit_date before entry_date")
    return d


@router.post("/api/tradelog")
def journal_add(t: Trade):
    d = _validate(t)
    with _lock:
        rows = _jl()
        d["id"] = uuid.uuid4().hex[:10]
        rows.append(d)
        _save(JOURNAL, rows)
    return journal_list()


@router.put("/api/tradelog/{tid}")
def journal_update(tid: str, t: Trade):
    d = _validate(t)
    with _lock:
        rows = _jl()
        for i, x in enumerate(rows):
            if x.get("id") == tid:
                d["id"] = tid
                rows[i] = d
                _save(JOURNAL, rows)
                return journal_list()
    raise HTTPException(404, "trade not found")


@router.delete("/api/tradelog/{tid}")
def journal_delete(tid: str):
    with _lock:
        rows = _jl()
        keep = [x for x in rows if x.get("id") != tid]
        if len(keep) == len(rows):
            raise HTTPException(404, "trade not found")
        _save(JOURNAL, keep)
    return journal_list()
