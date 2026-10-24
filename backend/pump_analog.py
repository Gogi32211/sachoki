"""🚀 Pump analogs (2026-10-24, user: "каждый день когда маркет закрывается пампы … анализировал и делал выводы если в
истории были такие же поведения").

Every session: the day's PUMPS (close >= +15 % over the previous close, close >= $2, dollar volume >= $10M) and, for
each, the K most similar pumps of the past with what happened next.

Portrait of a pump at its close (all known at that close):
  gap share (open gap / whole move) · intraday hold (close vs open) · close position in the day's range ·
  move in ATRs · volume vs the prior-20 mean · 5- and 20-day run-up before · RSI14 the day before ·
  distance of the prior close from the 252-day high · price level · EARNINGS (an SEC report on t-1 or t)
Analogs: nearest K in the standardized portrait, only among pumps with the same earnings flag, from history that
already has 60 sessions of outcome. Outcomes from the pump close: next open, 1 / 5 / 20 / 60-session returns, gave
back half the move within 20 sessions, back below the pre-pump close within 60, another +30 % within 60.

DESCRIPTIVE — not a sealed study, not a Brain input. Out-of-sample check (research_out/pump_analog_v1, 2024-26, n=9,719):
the analogs' 20-session median ranks NON-earnings pumps (Spearman 0.41, 0.32-0.56 inside every price band, every year;
day-clustered Q5-Q1 +34 pp) but NOT earnings pumps (≈0). Even the best non-earnings quintile fades (median −2 %): the
analogs sort how hard a pump fades, they do not find runners. Output data/pumps/latest.json (+ data/pumps/<date>.json), served by /api/pumps/latest.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sys
import time

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
OUT_DIR = os.path.join(os.path.dirname(HERE), "data", "pumps")
PUMP_MIN, MIN_PRICE, MIN_DV = 0.15, 2.0, 10e6
K = 40
FEATS = ["gap_share", "hold", "close_pos", "move_atr", "lvrel", "pre5", "pre20", "rsi_prev", "dist_hi", "lprice"]
t0 = time.time()
log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)


def _load() -> pd.DataFrame:
    import duckdb
    from studio.paths import ANALYTICS_DB
    from studio.db import UNIVERSE_PRIORITY_SQL as U
    c = duckdb.connect(ANALYTICS_DB, read_only=True)
    try:
        df = c.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v, rsi_14 rsi
            FROM bars WHERE universe <> 'index'
            QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf()
    finally:
        c.close()
    return df


def _features(df: pd.DataFrame) -> pd.DataFrame:
    g = df.groupby("ticker", sort=False)
    pc = g.c.shift(1)
    tr = np.maximum(df.h - df.l, np.maximum((df.h - pc).abs(), (df.l - pc).abs()))
    df["atr_prev"] = tr.groupby(df.ticker).transform(lambda s: s.ewm(alpha=1 / 14, adjust=False).mean()).groupby(df.ticker).shift(1)
    df["ret1"] = df.c / pc - 1
    move = df.c - pc
    df["gap_share"] = ((df.o - pc) / move.where(move.abs() > 0)).clip(-1, 2)
    df["hold"] = df.c / df.o - 1
    df["close_pos"] = ((df.c - df.l) / (df.h - df.l).where(df.h > df.l)).fillna(0.5)
    df["move_atr"] = (move / df.atr_prev).clip(-50, 50)
    vm = g.v.transform(lambda s: s.shift(1).rolling(20, min_periods=10).mean())
    df["lvrel"] = np.log((df.v / vm).clip(0.01, 1000))
    df["pre5"] = pc / g.c.shift(6) - 1
    df["pre20"] = pc / g.c.shift(21) - 1
    df["rsi_prev"] = g.rsi.shift(1)
    df["dist_hi"] = pc / g.h.transform(lambda s: s.shift(1).rolling(252, min_periods=60).max()) - 1
    df["lprice"] = np.log(df.c.clip(lower=0.01))
    # outcomes (from the pump close)
    df["nx_open"] = g.o.shift(-1) / df.c - 1
    for k in (1, 5, 20, 60):
        df[f"r{k}"] = g.c.shift(-k) / df.c - 1
    fmin20 = g.c.transform(lambda s: s[::-1].rolling(20, min_periods=1).min()[::-1].shift(-1))
    fmin60 = g.c.transform(lambda s: s[::-1].rolling(60, min_periods=1).min()[::-1].shift(-1))
    fmax60 = g.c.transform(lambda s: s[::-1].rolling(60, min_periods=1).max()[::-1].shift(-1))
    df["giveback_half_20"] = (fmin20 <= pc + 0.5 * move).astype(float)
    df["roundtrip_60"] = (fmin60 <= pc).astype(float)
    df["more30_60"] = (fmax60 >= df.c * 1.3).astype(float)
    df["has60"] = g.c.shift(-60).notna()
    return df


def _earn_flags(pumps: pd.DataFrame) -> np.ndarray:
    try:
        from earnings_feed import load
        ed = load()
    except Exception:
        ed = {}
    out = []
    for tk, d in zip(pumps.ticker, pumps.d):
        ds = ed.get(tk) or []
        d0 = dt.date.fromisoformat(d)
        out.append(any(0 <= (d0 - dt.date.fromisoformat(x)).days <= 3 for x in ds[-40:]))   # report on t-3..t
    return np.array(out)


def _report_due(rows: pd.DataFrame) -> np.ndarray:
    try:
        from earnings_feed import load
        ed = load()
    except Exception:
        return np.zeros(len(rows), bool)
    out = []
    for tk, d in zip(rows.ticker, rows.d):
        ds = [x for x in (ed.get(tk) or []) if x <= d]
        out.append(bool(ds) and 85 <= (dt.date.fromisoformat(d) - dt.date.fromisoformat(ds[-1])).days <= 100)
    return np.array(out, bool)


def _today_news(tk: str) -> dict:
    """The day's pumps only: headlines + raw event tags from the app's news endpoint — context for the reader. The tags
    are NOT used as the earnings flag: EARNINGS fires on "to announce results on …", old reports and merger news."""
    try:
        from brain.dossier import _news
        n = _news(tk)
    except Exception as e:
        return {"error": str(e)[:120]}
    ev = [e.get("type") for e in n.get("events") or [] if e.get("type")]
    return {"events": ev, "headlines": [h["headline"] for h in (n.get("headlines") or [])[:3]]}


def _stats(rows: pd.DataFrame) -> dict:
    if len(rows) == 0:
        return {"n": 0}
    pct = lambda s: round(float(s.median()) * 100, 1)
    return {"n": int(len(rows)), "next_open_med": pct(rows.nx_open), "r1_med": pct(rows.r1), "r5_med": pct(rows.r5),
            "r20_med": pct(rows.r20), "r60_med": pct(rows.r60), "p_up_20": round(float((rows.r20 > 0).mean()) * 100),
            "p_giveback_half_20": round(float(rows.giveback_half_20.mean()) * 100),
            "p_roundtrip_60": round(float(rows.roundtrip_60.mean()) * 100),
            "p_more30_60": round(float(rows.more30_60.mean()) * 100)}


def _verdict(a: dict, b: dict) -> str:
    """b = the baseline of the SAME pool (earnings pumps and non-earnings pumps behave very differently)."""
    if a.get("n", 0) < 10:
        return "too few similar pumps in history"
    gb, cont, r20 = a["p_giveback_half_20"], a["p_more30_60"], a["r20_med"]
    if r20 < 0 and (gb >= b["p_giveback_half_20"] + 8 or r20 <= b["r20_med"] - 10):
        return f"FADE-prone: {gb}% gave back half within 20 sessions, 20-session median {r20:+.0f}% (pool {b['r20_med']:+.0f}%)"
    if r20 > 0 and (cont >= b["p_more30_60"] + 8 or r20 >= b["r20_med"] + 10):
        return f"RUNNER-like: {cont}% added another +30% within 60 sessions, 20-session median {r20:+.0f}% (pool {b['r20_med']:+.0f}%)"
    return f"typical for its pool: half given back {gb}% of the time, 20-session median {r20:+.0f}% (pool {b['r20_med']:+.0f}%)"


def run(date: str | None = None) -> dict:
    df = _features(_load()); log("features", len(df))
    pumps = df[(df.ret1 >= PUMP_MIN) & (df.c >= MIN_PRICE) & (df.c * df.v >= MIN_DV) & df.atr_prev.notna()].copy()
    pumps["earn"] = _earn_flags(pumps)
    day = date or df.d.max()
    today = pumps[pumps.d == day].copy()
    news = {tk: _today_news(tk) for tk in today.ticker}
    # the SEC feed refreshes weekly, so last night's report is often not in it yet: a ticker whose last filed report is
    # 85-100 days old is due → its pump today is treated as an earnings pump ("due")
    today["earn_src"] = np.where(today.earn, "sec", "")
    due = _report_due(today)
    today.loc[~today.earn & due, "earn_src"] = "due"
    today["earn"] = today.earn | due
    hist = pumps[pumps.has60 & (pumps.d < day)].dropna(subset=FEATS + ["r60"]).copy()
    mu, sd = hist[FEATS].mean(), hist[FEATS].std().replace(0, 1)
    base = {**_stats(hist), "earn": _stats(hist[hist.earn]), "no_earn": _stats(hist[~hist.earn])}
    out = []
    for _, p in today.sort_values("ret1", ascending=False).iterrows():
        pool = hist[hist.earn == p.earn]
        z = ((pool[FEATS] - mu) / sd).to_numpy(); zp = ((p[FEATS].astype(float) - mu) / sd).fillna(0).to_numpy()
        dist = np.sqrt(np.nansum((z - zp) ** 2, axis=1))
        idx = np.argsort(dist)[:K]; nb = pool.iloc[idx]
        st = _stats(nb)
        out.append({"ticker": p.ticker, "close": round(float(p.c), 2), "ret": round(float(p.ret1) * 100, 1),
                    "gap": round(float(p.o / (p.c / (1 + p.ret1)) - 1) * 100, 1), "hold": round(float(p.hold) * 100, 1),
                    "vol_x": round(float(np.exp(p.lvrel)), 1), "pre20": round(float(p.pre20) * 100, 1) if p.pre20 == p.pre20 else None,
                    "rsi_prev": round(float(p.rsi_prev), 0) if p.rsi_prev == p.rsi_prev else None,
                    "dist_hi": round(float(p.dist_hi) * 100, 1) if p.dist_hi == p.dist_hi else None, "earnings": bool(p.earn), "earnings_src": p.earn_src or None,
                    "news_events": news[p.ticker].get("events", []), "headlines": news[p.ticker].get("headlines", []),
                    "analogs": st, "similarity": round(float(np.median(dist[idx])), 2),
                    "examples": [{"ticker": r.ticker, "date": r.d, "ret": round(float(r.ret1) * 100), "r20": round(float(r.r20) * 100)}
                                 for r in nb.head(5).itertuples()],
                    "verdict": _verdict(st, base["earn" if p.earn else "no_earn"]),
                    "reliable": not bool(p.earn)})
    res = {"date": day, "built": dt.datetime.now().isoformat(timespec="seconds"), "n_pumps": len(out),
           "rule": f"close >= +{PUMP_MIN*100:.0f}% vs prior close, close >= ${MIN_PRICE:.0f}, dollar volume >= ${MIN_DV/1e6:.0f}M",
           "history_pumps": base["n"], "base": base, "pumps": out,
           "note": ("Descriptive: what the 40 most similar past pumps did next. Out of sample 2024-26 the analogs rank "
                    "non-earnings pumps (ρ 0.41) but not earnings pumps (ρ≈0). Not a Brain signal.")}
    os.makedirs(OUT_DIR, exist_ok=True)
    for name in (f"{day}.json", "latest.json"):
        tmp = os.path.join(OUT_DIR, name + ".tmp")
        with open(tmp, "w") as f:
            json.dump(res, f, ensure_ascii=False, default=str)
        os.replace(tmp, os.path.join(OUT_DIR, name))
    log("pumps", len(out), "history", base["n"], "→", os.path.join(OUT_DIR, "latest.json"))
    return res


if __name__ == "__main__":
    r = run(sys.argv[1] if len(sys.argv) > 1 else None)
    for p in r["pumps"][:15]:
        print(f"{p['ticker']:6s} {p['ret']:+6.1f}%  gap {p['gap']:+5.1f}  vol×{p['vol_x']:<5} earn={p['earnings']!s:5s} → {p['verdict']}")
