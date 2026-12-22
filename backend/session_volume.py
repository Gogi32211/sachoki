"""📊 Session volume split — PM / RTH / AH per daily bar (2026-12-22, user ✅ "RTH/AH სვეტები და AH ნიშანი").

Why: the app's 1D `volume` is the WHOLE day (pre-market 04:00-09:30 + regular 09:30-16:00 + after-hours 16:00-20:00 ET, Massive
daily aggs) while `close` is the regular-session close. So a VOL "20×" chip can be produced by after-hours volume that did not
exist at 16:00 (XOS 2025-02-19: DB 1,995,215 = RTH 14,776 + AH 1,974,489). Measured 2024-26: 8 % of 20× and 5.6 % of 10×
days are AH-driven, but the big next-day winners after a spike are almost all of them. Book21 (next-open entry) is not
leaked — AH is public before the open; close-entry and close→close tables are. Memory: reference_daily_volume_includes_ah.

Source: intraday_1m/B/<sym>/<year>.parquet (UTC ms, all sessions, 2022 →, nightly top-up m1_daily_update.py). Early closes
(13:00) from exchange_calendars XNYS — AH starts at the early close.
Columns per (ticker, date):
  pm_v, rth_v, ah_v         volume by session (1m sums)
  ah_pct                    ah_v / (pm_v + rth_v + ah_v)
  vol_ratio_at_close        (pm_v + rth_v)[t] / whole-day volume[t-1] — the app's VOL ratio as it stood at the close
  vol_ratio_full            whole-day[t] / whole-day[t-1]             — what the app's VOL chip uses (1m basis)
  rth_vol_ratio             rth_v[t] / rth_v[t-1]
  ah_price_pct              last AH 1m close / last regular-session 1m close − 1 (NaN when no AH trade)
Existing VOL 5×/10×/20×, scores, Book21 and sealed studies are NOT changed — this is an extra layer.
  build:  python session_volume.py build [--full] [--workers 6]
            default = current + previous year files only (nightly), --full = 2022 → today
          research store: QUANT_RESEARCH/source_data/research_features/session_volume/daily.parquet (every day)
          app store:      data/session_volume.parquet (days with vol_ratio_full >= 4.5 only — the VOL chip days)
  app:    attach_bars(result, ticker) → b['svol'] = [pm_v, rth_v, ah_v, ah_pct, ratio_at_close, ratio_full, rth_ratio, ah_price_pct,
                                    app_ratio_at_close]  (app basis: chip ratio × pre-close share)"""
from __future__ import annotations

import os
import sys
import time

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
SRC = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m/B"
RESEARCH = "/Volumes/QUANT_RESEARCH/source_data/research_features/session_volume/daily.parquet"
STORE = os.path.join(ROOT, "data", "session_volume.parquet")
APP_MIN_RATIO = 4.5
COLS = ["pm_v", "rth_v", "ah_v", "ah_pct", "vol_ratio_at_close", "vol_ratio_full", "rth_vol_ratio", "ah_price_pct"]

_CLOSE_MIN: dict | None = None


def _close_minutes() -> dict:
    """session date (YYYY-MM-DD) → regular-session close as minutes after ET midnight (960, or 780 on early closes)."""
    global _CLOSE_MIN
    if _CLOSE_MIN is None:
        import exchange_calendars as xc
        cal = xc.get_calendar("XNYS", start="2021-12-01")
        closes = cal.schedule["close"].dt.tz_convert("America/New_York")
        _CLOSE_MIN = {str(d)[:10]: int(c.hour * 60 + c.minute) for d, c in zip(cal.schedule.index, closes)}
    return _CLOSE_MIN


def one_symbol(args) -> pd.DataFrame | None:
    sym, years, keep_from = args
    parts = []
    for y in years:
        p = os.path.join(SRC, sym, f"{y}.parquet")
        if os.path.exists(p):
            x = pd.read_parquet(p, columns=["t", "c", "v"])
            if len(x):
                parts.append(x)
    if not parts:
        return None
    m = pd.concat(parts, ignore_index=True).drop_duplicates("t").sort_values("t")
    if m.empty:
        return None
    ts = pd.to_datetime(m.t.to_numpy(), unit="ms", utc=True).tz_convert("America/New_York")
    day = np.asarray(ts.strftime("%Y-%m-%d")); hm = ts.hour.to_numpy() * 60 + ts.minute.to_numpy()
    cm = _close_minutes()
    cl = np.array([cm.get(d, -1) for d in day])
    ok = cl > 0                                                       # drop non-sessions (weekend / holiday prints)
    sess = np.where(hm < 240, -1, np.where(hm < 570, 0, np.where(hm < cl, 1, np.where(hm < 1200, 2, -1))))
    ok &= sess >= 0
    f = pd.DataFrame({"day": day[ok], "s": sess[ok], "v": m.v.to_numpy(float)[ok], "c": m.c.to_numpy(float)[ok]})
    if f.empty:
        return None
    vol = f.pivot_table(index="day", columns="s", values="v", aggfunc="sum", fill_value=0.0)
    for s in (0, 1, 2):
        if s not in vol:
            vol[s] = 0.0
    last = f.groupby(["day", "s"]).c.last().unstack()
    out = pd.DataFrame({"date": vol.index, "pm_v": vol[0].to_numpy(), "rth_v": vol[1].to_numpy(), "ah_v": vol[2].to_numpy()})
    out = out[(out.rth_v > 0)].reset_index(drop=True)                 # a session row needs regular-session trades
    if out.empty:
        return None
    full = out.pm_v + out.rth_v + out.ah_v
    prev_full = full.shift(1); prev_rth = out.rth_v.shift(1)
    out["ah_pct"] = out.ah_v / full
    out["vol_ratio_at_close"] = (out.pm_v + out.rth_v) / prev_full.where(prev_full > 0)
    out["vol_ratio_full"] = full / prev_full.where(prev_full > 0)
    out["rth_vol_ratio"] = out.rth_v / prev_rth.where(prev_rth > 0)
    rc = last.get(1).reindex(out.date).to_numpy(float) if 1 in last else np.full(len(out), np.nan)
    ac = last.get(2).reindex(out.date).to_numpy(float) if 2 in last else np.full(len(out), np.nan)
    with np.errstate(invalid="ignore", divide="ignore"):
        out["ah_price_pct"] = np.where(rc > 0, ac / rc - 1.0, np.nan)
    out = out[out.date >= keep_from]
    out.insert(0, "ticker", sym)
    return out


def build(full: bool = False, workers: int = 6) -> None:
    from multiprocessing import Pool
    t0 = time.time()
    if not os.path.isdir(SRC):
        print("session volume: QUANT_RESEARCH not mounted — skipped"); return
    yr = pd.Timestamp.now(tz="America/New_York").year
    if full or not os.path.exists(RESEARCH):
        years, keep_from = list(range(2022, yr + 1)), "2022-01-01"
    else:
        years, keep_from = [yr - 1, yr], f"{yr}-01-01"                  # previous year only feeds Jan-2's 'previous day'
    syms = sorted(d for d in os.listdir(SRC) if os.path.isdir(os.path.join(SRC, d)))
    _close_minutes()
    with Pool(workers) as pool:
        res = [r for r in pool.imap_unordered(one_symbol, [(s, years, keep_from) for s in syms], chunksize=16) if r is not None]
    new = pd.concat(res, ignore_index=True)
    for c in COLS:
        new[c] = new[c].astype("float32") if c not in ("pm_v", "rth_v", "ah_v") else new[c].astype("float64")
    if not (full or not os.path.exists(RESEARCH)):
        old = pd.read_parquet(RESEARCH)
        new = pd.concat([old[old.date < keep_from], new], ignore_index=True)
    new = new.sort_values(["ticker", "date"]).reset_index(drop=True)
    os.makedirs(os.path.dirname(RESEARCH), exist_ok=True)
    tmp = RESEARCH + ".tmp"; new.to_parquet(tmp, index=False, row_group_size=500_000); os.replace(tmp, RESEARCH)
    app = new[new.vol_ratio_full >= APP_MIN_RATIO]
    tmp = STORE + ".tmp"; app.to_parquet(tmp, index=False); os.replace(tmp, STORE)
    ah_born = app[(app.vol_ratio_full >= 20) & (app.vol_ratio_at_close < 20)]
    print(f"session volume: {len(new):,} rows · {new.ticker.nunique()} syms · {new.date.min()} → {new.date.max()} · "
          f"app {len(app):,} spike days ({len(ah_born):,} 20× born after the close) · years {years[0]}-{years[-1]} · {time.time() - t0:.0f}s")


def attach_bars(result: list, ticker: str) -> None:
    if not os.path.exists(STORE):
        return
    import duckdb
    with duckdb.connect() as cc:                          # own connection (never the shared default)
        rows = cc.execute(f"SELECT date, {', '.join(COLS)} FROM '{STORE}' WHERE ticker = ?", [ticker.upper()]).fetchall()
    def _r(x, k):
        return None if x is None or not np.isfinite(x) else round(float(x), k)
    m = {str(r[0])[:10]: [int(r[1]), int(r[2]), int(r[3]), _r(r[4], 4), _r(r[5], 2), _r(r[6], 2), _r(r[7], 2), _r(r[8], 4)] for r in rows}
    prev = None
    for b in result:
        v = m.get(str(b.get("date"))[:10])
        if v:
            # [8] = the app's own VOL ratio (DB whole-day volume / previous bar) × share traded before the close — same basis as the chip
            pv = float(prev.get("volume") or 0) if prev else 0.0
            v = v + [round(float(b.get("volume") or 0) / pv * (1.0 - (v[3] or 0.0)), 2) if pv > 0 and v[3] is not None else None]
            b["svol"] = v
        prev = b


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "build":
        w = int(sys.argv[sys.argv.index("--workers") + 1]) if "--workers" in sys.argv else 6
        build(full="--full" in sys.argv, workers=w)
