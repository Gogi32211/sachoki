"""🔭 Big-move odds — Superchart display row + CSV + nightly snapshot (2026-12-13, user "ki, pirveli — 🔭 rigi aps davamate da csv-shic
iyos rom istoriac sheiqmnas da vnaxot"). DISPLAY ONLY — the odds of a big move, NOT a trade signal: more axes raised the odds of a big
move but made a stop-trade WORSE (BIG_MOVE_ANATOMY_V1 trade check, IGNITION_MAP_V1, LOUD_WINDOW_VETO_V1 0/2).

Per 1D bar, causal (only bars ≤ t; ≥ 260 bars of history, else nothing):
  A1 calming volatility   ATR14 / ATR14 20 bars ago ≤ 0.911
  A2 quiet volume         max volume of the 10 bars t−9..t ÷ the 20-day average volume at t−10 ≤ 1.514
  A3 no recent earnings   no report date (studio earnings_dates.json) in [date(t−10), date(t)]
  A4 deep below the high  close / max(high of the last 250 bars) − 1 ≤ −39.9 %
bm = number of axes (0-4). bm_p = the 20-year chance (Book21 2004-26) that a big up-move (max high within 20 bars ≥ +25 % and ≥ 6 ATR)
starts within 20 bars, for this axis count AND this ATR% quintile; bm_exp = the chance for the ATR quintile alone; bm_x = bm_p / bm_exp.
Table: backend/data/bigmove_odds_table.json (research_out/big_move_anatomy_v1/odds_table.py). 20 years: 0 axes 0.48×, 4 axes 1.31× of
the ATR expectation (all eras, all price bands). The research A3 used SEC reaction sessions; the app uses report dates (close proxy).
Bar fields: bm, bm_ax ("ATR VOL ERN 52W" subset), bm_p, bm_exp, bm_x, bm_q, bm_atrchg, bm_volmax, bm_off52.
Nightly: `python bigmove_odds.py snapshot` appends today's values for every ticker to
research_out/bigmove_odds_fwd/snap/YYYY-MM.parquet (+ MANIFEST.jsonl) — point-in-time history that is never recomputed."""
import os, json, time
import numpy as np
import pandas as pd

_HERE = os.path.dirname(os.path.abspath(__file__)); _ROOT = os.path.dirname(_HERE)
_D1 = os.path.join(_ROOT, "data", "studio_analytics.duckdb")
_TABLE = os.path.join(_HERE, "data", "bigmove_odds_table.json")
_EARN = "/Volumes/QUANT_RESEARCH/source_data/studio/earnings_dates.json"
_SNAP = os.path.join(_ROOT, "research_out", "bigmove_odds_fwd", "snap")
WARM = 260
AXES = ("ATR", "VOL", "ERN", "52W")

_T: dict = {}
_E: list = [0.0, {}]
_CACHE: dict = {}


def _table() -> dict:
    if not _T:
        _T.update(json.load(open(_TABLE)))
    return _T


def _earn() -> dict:
    """{ticker: sorted array of report dates 'YYYY-MM-DD'} — reloaded when the file changes."""
    try:
        mt = os.path.getmtime(_EARN)
    except OSError:
        return {}
    if _E[0] != mt:
        raw = json.load(open(_EARN))
        _E[1] = {k.upper(): np.array(sorted(v)) for k, v in raw.items() if isinstance(v, list)}
        _E[0] = mt
    return _E[1]


def _arrays(d, h, c, v, atr, av20, ed):
    """Per-bar axis values for one ticker (numpy arrays in date order). ed = sorted report dates (or empty)."""
    T = _table(); cut = T["cuts"]; n = len(c)
    roll = lambda x, w, fn: getattr(pd.Series(x).rolling(w, min_periods=w), fn)().to_numpy()
    with np.errstate(invalid="ignore", divide="ignore"):
        atrchg = np.r_[np.full(min(20, n), np.nan), atr[20:] / atr[:-20]] if n > 20 else np.full(n, np.nan)
        volmax = roll(v, 10, "max") / (np.r_[np.full(min(10, n), np.nan), av20[:-10]] if n > 10 else np.full(n, np.nan))
        off52 = (c / roll(h, 250, "max") - 1) * 100
    a1 = atrchg <= cut["atr_chg20"]; a2 = volmax <= cut["volmax10_x"]; a4 = off52 <= cut["off_52w_high_%"]
    lo = np.r_[np.full(min(10, n), ""), d[:-10]] if n > 10 else np.full(n, "")
    if len(ed):
        cnt_e = np.searchsorted(ed, d, side="right") - np.searchsorted(ed, lo, side="left")
        a3 = (cnt_e == 0) | (lo == "")
    else:
        a3 = np.ones(n, bool)
    return atrchg, volmax, off52, a1, a2, a3, a4


def _rows(d, h, c, v, atr, av20, ed, only_last=False):
    T = _table(); qs = np.array(T["atr_pct_quintile_edges"]) / 100
    atrchg, volmax, off52, a1, a2, a3, a4 = _arrays(d, h, c, v, atr, av20, ed)
    n = len(c); out = {}
    rng = [n - 1] if only_last else range(WARM, n)
    for t in rng:
        if t < WARM or not (np.isfinite(atrchg[t]) and np.isfinite(volmax[t]) and np.isfinite(off52[t]) and c[t] > 0 and atr[t] > 0):
            continue
        ax = [nm for nm, ok in zip(AXES, (a1[t], a2[t], a3[t], a4[t])) if ok]; k = len(ax)
        q = int(np.searchsorted(qs, atr[t] / c[t]))
        p = T["P_by_q_count"][str(q)][str(k)]; e = T["P_by_q"][str(q)]
        out[d[t]] = {"bm": k, "bm_ax": " ".join(ax), "bm_p": round(p, 2), "bm_exp": round(e, 2), "bm_x": round(p / e, 2) if e else None,
                     "bm_q": q, "bm_atrchg": round(float(atrchg[t]), 3), "bm_volmax": round(float(volmax[t]), 2), "bm_off52": round(float(off52[t]), 1)}
    return out


def compute(ticker: str) -> dict:
    """{YYYY-MM-DD: fields} for the ticker's whole daily history in the app DB (cached 30 min per DB mtime)."""
    import duckdb
    from studio.db import UNIVERSE_PRIORITY_SQL as _UPS
    tk = ticker.upper()
    mt = os.path.getmtime(_D1) if os.path.exists(_D1) else 0
    hit = _CACHE.get(tk)
    if hit and hit[0] == mt and time.time() - hit[1] < 1800:
        return hit[2]
    con = duckdb.connect(_D1, read_only=True)
    try:
        from studio.fill_paths import bars_con; con = bars_con(con, tk)
        df = con.execute(f"""SELECT CAST(date AS VARCHAR)[:10] d, high, close, volume, atr_14, avg_vol_20d FROM bars
                            WHERE ticker = ? AND universe <> 'index'
                            QUALIFY row_number() OVER (PARTITION BY date ORDER BY {_UPS}) = 1 ORDER BY date""", [tk]).fetchdf()
    finally:
        con.close()
    out = {}
    if len(df) > WARM:
        out = _rows(df.d.to_numpy().astype(str), df.high.to_numpy(float), df.close.to_numpy(float), df.volume.to_numpy(float),
                    df.atr_14.to_numpy(float), df.avg_vol_20d.to_numpy(float), _earn().get(tk, np.array([])))
    _CACHE[tk] = (mt, time.time(), out)
    return out


def attach_bars(result: list, ticker: str, tf: str = "1d") -> None:
    if not result or not ticker or str(tf).lower() not in ("1d", "d", "1day", "day"):
        return
    m = compute(ticker)
    if not m:
        return
    for b in result:
        x = m.get(str(b.get("date"))[:10])
        if x:
            b.update(x)


def snapshot() -> dict:
    """Append the newest bar's values for every ticker (app DB) to research_out/bigmove_odds_fwd/snap/<YYYY-MM>.parquet."""
    import duckdb
    from studio.db import UNIVERSE_PRIORITY_SQL as _UPS
    con = duckdb.connect(_D1, read_only=True)
    try:
        top = con.execute("SELECT max(date) FROM bars WHERE universe = 'sp500'").fetchone()[0]
        df = con.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, high, close, volume, atr_14, avg_vol_20d FROM bars
                            WHERE universe <> 'index' AND date >= CAST(? AS DATE) - INTERVAL 450 DAY
                            QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {_UPS}) = 1 ORDER BY ticker, date""", [top]).fetchdf()
    finally:
        con.close()
    top = str(top)[:10]; E = _earn(); rows = []
    for tk, g in df.groupby("ticker", sort=False):
        if len(g) <= WARM or g.d.iloc[-1] != top:
            continue
        r = _rows(g.d.to_numpy().astype(str), g.high.to_numpy(float), g.close.to_numpy(float), g.volume.to_numpy(float),
                  g.atr_14.to_numpy(float), g.avg_vol_20d.to_numpy(float), E.get(tk.upper(), np.array([])), only_last=True)
        if top in r:
            rows.append({"date": top, "ticker": tk, "close": float(g.close.iloc[-1]), **r[top]})
    S = pd.DataFrame(rows)
    os.makedirs(_SNAP, exist_ok=True)
    p = os.path.join(_SNAP, f"{top[:7]}.parquet")
    if os.path.exists(p):
        old = pd.read_parquet(p); S = pd.concat([old[old.date != top], S], ignore_index=True)
    S.to_parquet(p, index=False)
    day = S[S.date == top]
    rec = {"date": top, "written": time.strftime("%Y-%m-%dT%H:%M:%S"), "tickers": int(len(day)),
           "by_axes": {str(k): int((day.bm == k).sum()) for k in range(5)}}
    with open(os.path.join(_SNAP, "MANIFEST.jsonl"), "a") as f:
        f.write(json.dumps(rec) + "\n")
    return rec


if __name__ == "__main__":
    import sys
    sys.path.insert(0, _HERE)
    if len(sys.argv) > 1 and sys.argv[1] == "snapshot":
        print(json.dumps(snapshot()))
    elif len(sys.argv) > 1:
        m = compute(sys.argv[1]); ks = sorted(m)[-5:]
        print(len(m), {k: m[k] for k in ks})
