"""TZ 4H / TZ 1H rows — 4H / 1H T/Z arrows on the DAILY Superchart (2026-12-02, user 'ki, samive gaakete': show the 4H / 1H arrows).

Research: research_out/tz_arrows_intra (TZ_ARROWS_INTRA). 1H Z6 ↑ PASSED (forward Z6_1H_FWD_V1, read 2029-12-31); every other side ⚠️.
The app's own 4h / 1h charts use clock bars with extended hours (03:00, 07:00 … ET), which are NOT the research bars — so the arrows
live on the daily chart instead: each day lists its arrow bars with the bar's start time (4H 09:30 / 13:30; 1H 09:30 … 15:30).
Bars: regular session 09:30-16:00 ET from bars_from_1m (nightly), rescaled to the lake basis with the CARRIED factor (changes only on a
≥ 3 % jump), codes = signal_engine; atoms = the PREVIOUS lake day (an intraday bar cannot know today's daily marks).
  build:  python tz_arrows_intra.py build [since]  → data/tz_arrows_intra.parquet (ticker, date, tf, bin, code, arrow, score, n_up, n_dn)
  app:    attach_bars(result, ticker) → b['tz4h'] / b['tz1h'] = [[code, arrow, 'HH:MM', n_up, n_dn], …] (arrow bars only)."""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
RULES = json.load(open(os.path.join(HERE, "tz_arrows_intra_rules.json")))
STORE = os.path.join(ROOT, "data", "tz_arrows_intra.parquet")
HIST = os.path.join(ROOT, "data", "hist", "tz_arrows_intra_hist.parquet")   # 2004-01 … 2025-05 (≤ 2021 from hist_{tf}.duckdb, intra_hist), hist_build/hist_arrows_rowscore.py
SRC = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m"
TIMES = {"4h": ["09:30", "13:30"], "1h": ["09:30", "10:30", "11:30", "12:30", "13:30", "14:30", "15:30"]}


def _carry(ur, fu, tid):
    fc = fu.copy()
    for k in range(1, len(ur)):
        if tid[ur[k]] == tid[ur[k - 1]] and ur[k] == ur[k - 1] + 1 and np.isfinite(fc[k - 1]) and fc[k - 1] > 0 and abs(fu[k] / fc[k - 1] - 1) < 0.03:
            fc[k] = fc[k - 1]
    return fc


def compute(st, paths, tf: str, since: str) -> pd.DataFrame:
    import sys
    sys.path.insert(0, HERE)
    from signal_engine import compute_signals
    tid = np.asarray(st.tid).astype(np.int64); day = np.asarray(st.day).astype(np.int64); N = len(tid)
    dstr = np.asarray([str(x)[:10] for x in st.days])
    B = pd.read_parquet(paths.BARS, columns=["sym", "close"])
    tick = B.sym.astype(str).str.split("~").str[0].to_numpy(); lc = B.close.to_numpy(float); del B
    lo = dstr[max(0, np.searchsorted(dstr, since) - 10)]                         # a few days before `since` for the previous bar
    keep = dstr[day] >= lo
    K = pd.DataFrame({"ticker": tick[keep], "d": dstr[day[keep]], "row": np.flatnonzero(keep)}).drop_duplicates(["ticker", "d"], keep="last")
    parts = []
    for t, g in K.groupby("ticker"):
        f = f"{SRC}/{tf}/{t}.parquet"
        if not os.path.exists(f):
            continue
        x = pd.read_parquet(f, columns=["day", "b", "open", "high", "low", "close"]); x["day"] = x.day.astype(str).str[:10]
        x = x[x.day >= lo].merge(g[["d", "row"]], left_on="day", right_on="d")
        if len(x):
            parts.append(pd.DataFrame({"row": x.row.to_numpy(np.int64), "bin": x.b.to_numpy(np.int64), "open": x.open.to_numpy(float),
                                       "high": x.high.to_numpy(float), "low": x.low.to_numpy(float), "close": x.close.to_numpy(float)}))
    if not parts:
        return pd.DataFrame()
    P = pd.concat(parts, ignore_index=True).sort_values(["row", "bin"]).reset_index(drop=True); del parts
    r = P.row.to_numpy(np.int64); lastc = P.groupby("row").close.transform("last").to_numpy(float)
    ur, ui = np.unique(r, return_index=True); fc = _carry(ur, lc[ur] / lastc[ui], tid)
    fac = fc[np.searchsorted(ur, r)]
    for c_ in ("open", "high", "low", "close"):
        P[c_] = P[c_].to_numpy(float) * fac
    ok = np.isfinite(fac) & (fac > 0); P = P[ok].reset_index(drop=True); r = P.row.to_numpy(np.int64); bn = P.bin.to_numpy(np.int64)
    prev_ok = np.zeros(len(P), bool)
    prev_ok[1:] = ((r[1:] == r[:-1]) & (bn[1:] == bn[:-1] + 1)) | ((r[1:] == r[:-1] + 1) & (tid[r[1:]] == tid[r[:-1]]) & (bn[1:] == 0))
    code = compute_signals(P[["open", "high", "low", "close"]]).sig_name.to_numpy().astype(object); code[~prev_ok] = "NONE"
    sel = (dstr[day[r]] >= since) & (r >= 1) & (tid[np.maximum(r - 1, 0)] == tid[r])   # a previous lake day on the same chain
    out = []; buf = np.zeros(N, bool)
    for cd, R in RULES["tf"].get(tf, {}).items():
        k = np.flatnonzero(sel & (code == cd))
        if not len(k):
            continue
        ev = r[k] - 1                                                          # the previous lake day = the atoms' day
        prevs = []
        for j in range(1, 6):
            i2 = ev - j; okj = i2 >= 0; i3 = np.where(okj, i2, 0); prevs.append((i3, okj & (tid[i3] == tid[ev])))
        u = np.zeros(len(ev), np.int16); dn = np.zeros(len(ev), np.int16)
        for f in R["families"]:
            pres = np.zeros(len(ev), bool)
            for nm, win in f["members"]:
                if nm.startswith("C:bin="):
                    pres |= bn[k] == int(nm.split("=")[1]); continue
                if nm.startswith(("P:", "C:")):
                    a, v = nm.split("="); pres |= np.asarray(st.dense_arr(a))[ev] == int(v); continue
                if nm not in st.idx:
                    continue
                rows = st.atom_rows(nm); buf[rows] = True; h = buf[ev].copy()
                if win != "t":
                    for i3, okk in prevs:
                        h |= okk & buf[i3]
                buf[rows] = False; pres |= h
            if f["sign"] > 0:
                u += pres
            else:
                dn += pres
        sc = u - dn
        arrow = np.where((sc >= 2) & ("up" in R["show"]), "up", np.where((sc <= -2) & ("dn" in R["show"]), "dn", ""))
        m = arrow != ""
        if m.any():
            out.append(pd.DataFrame({"row": r[k][m], "ticker": tick[r[k][m]], "date": dstr[day[r[k][m]]], "tf": tf, "bin": bn[k][m].astype(np.int8),
                                     "code": cd, "arrow": arrow[m], "score": sc[m].astype(np.int16), "n_up": u[m], "n_dn": dn[m]}))
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def build(since: str = "2025-06-01") -> None:
    import sys
    import time
    sys.path.insert(0, HERE)
    from analytics import paths
    from analytics.engine import Store
    t0 = time.time(); st = Store.get()
    A = pd.concat([compute(st, paths, tf, since) for tf in ("4h", "1h")], ignore_index=True)
    tmp = STORE + ".tmp"; A.drop(columns=["row"]).to_parquet(tmp, index=False); os.replace(tmp, STORE)
    s = {tf: f"{len(g)} arrows, last {g.date.max()}" for tf, g in A.groupby("tf")}
    print(f"tz arrows 4H/1H: {s} since {since} · {time.time() - t0:.0f}s")


def attach_bars(result: list, ticker: str) -> None:
    if not os.path.exists(STORE):
        return
    import duckdb
    with duckdb.connect() as cc:                          # own connection (never the shared default)
        rows = cc.execute(f"SELECT date, tf, bin, code, arrow, n_up, n_dn FROM '{STORE}' WHERE ticker = ? ORDER BY date, tf, bin",
                          [ticker.upper()]).fetchall()
        # history 2022-01 … the live store's start (2026-12-10): hist_build/hist_arrows_rowscore.py intra, same rules
        if result and str(result[0].get("date"))[:10] < "2025-06-01" and os.path.exists(HIST):
            rows += cc.execute(f"SELECT date, tf, bin, code, arrow, n_up, n_dn FROM '{HIST}' WHERE ticker = ? ORDER BY date, tf, bin",
                               [ticker.upper()]).fetchall()
    m: dict = {}
    for d, tf, bn, cd, a, u, n in rows:
        m.setdefault((str(d)[:10], tf), []).append([cd, a, TIMES[tf][int(bn)] if int(bn) < len(TIMES[tf]) else f"#{bn}", int(u), int(n)])
    for b in result:
        dd = str(b.get("date"))[:10]
        for tf, k in (("4h", "tz4h"), ("1h", "tz1h")):
            v = m.get((dd, tf))
            if v:
                b[k] = v


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "build":
        build(sys.argv[2] if len(sys.argv) > 2 else "2025-06-01")
