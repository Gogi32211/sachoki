"""TZ W / TZ M rows — weekly and monthly T/Z codes with their ⚠️ arrows on the daily Superchart (2026-12-02, user: '9-ive gamoachine,
chartze me tviton vnaxav, ogond calke xazi … W da M isrebi … gamoCndes Sesabamis kvirisas, rogorc gvaqvs es').

Research: research_out/tz_arrows_tf (TZ_ARROWS_TF, the 1D TZ_ARROWS_V2 procedure on weekly / monthly codes). Nothing PASSED:
1W 4 exploratory + 5 weak sides, 1M 1 weak side (backend/tz_arrows_tf_rules.json). Display only.
Bars: Mon-Fri weeks and calendar months built from the lake's daily bars per chain (open first, high max, low min, close last); only
COMPLETE periods (the running week / month is never shown — it would repaint); codes = signal_engine.compute_signals; each period is
stamped on its LAST trading day (like 📶W / 🔄W). Arrow families evaluated on that day (members [t]) or its last 6 days ([t-5..t]).
  build:  python tz_arrows_tf.py build [since]  → data/tz_arrows_tf.parquet (ticker, date, tf, code, arrow, score, n_up, n_dn)
  app:    attach_bars(result, ticker) → b['tzw'] / b['tzm'] (code), b['tzw_arrow'] / b['tzm_arrow'] ('up'|'dn'), b['tzw_n'] / b['tzm_n']."""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
RULES = json.load(open(os.path.join(HERE, "tz_arrows_tf_rules.json")))
STORE = os.path.join(ROOT, "data", "tz_arrows_tf.parquet")


def period_over(last, tf: str) -> bool:
    """Is `last` (a session) the last session of its week / month? By the NYSE calendar: a week can end on a Thursday (Good Friday,
    New Year's Day 2027) and a month before its last weekday (Memorial Day 2027-05-31)."""
    import exchange_calendars as xc
    last = pd.Timestamp(str(last)[:10])
    nxt = xc.get_calendar("XNYS").date_to_session(last + pd.Timedelta(days=1), direction="next")
    if tf == "1w":
        return nxt - pd.Timedelta(days=nxt.weekday()) > last
    return (nxt.year, nxt.month) != (last.year, last.month)


def period_codes(st, paths, tf: str) -> pd.DataFrame:
    """Complete weekly / monthly bars per chain with their T/Z code, stamped on the period's last daily lake row."""
    import sys
    sys.path.insert(0, HERE)
    from signal_engine import compute_signals
    tid = np.asarray(st.tid).astype(np.int64); day = np.asarray(st.day).astype(np.int64)
    days = pd.to_datetime(pd.Index([str(x)[:10] for x in st.days]))
    B = pd.read_parquet(paths.BARS, columns=["sym", "open", "high", "low", "close"])
    dt = days[day]
    if tf == "1w":
        key = (dt - pd.to_timedelta(dt.weekday, unit="D")).values.astype("datetime64[D]").astype(np.int64)
    else:
        key = (dt.year * 12 + dt.month - 1).to_numpy().astype(np.int64)
    g = np.r_[True, (tid[1:] != tid[:-1]) | (key[1:] != key[:-1])]
    s0 = np.flatnonzero(g); en = np.r_[s0[1:] - 1, len(tid) - 1]
    P = pd.DataFrame({"row": en, "tid": tid[en], "key": key[en], "open": B.open.to_numpy(float)[s0], "close": B.close.to_numpy(float)[en],
                      "high": np.maximum.reduceat(B.high.to_numpy(float), s0), "low": np.minimum.reduceat(B.low.to_numpy(float), s0)})
    # the period that holds the lake's last day is complete only if that day is its last session
    last = days[-1]; done = period_over(last, tf)
    if tf == "1w":
        lk = int(np.datetime64((last - pd.Timedelta(days=last.weekday())).date(), "D").astype(np.int64))
    else:
        lk = int(last.year * 12 + last.month - 1)
    P = P[(P.key < lk) | ((P.key == lk) & done)].reset_index(drop=True)
    S = compute_signals(P[["open", "high", "low", "close"]])
    first = np.r_[True, P.tid.to_numpy()[1:] != P.tid.to_numpy()[:-1]]
    code = S.sig_name.to_numpy().astype(object); code[first] = "NONE"
    P["code"] = code
    P["sym"] = B.sym.astype(str).to_numpy()[P.row.to_numpy()]
    P["d"] = days[day[P.row.to_numpy()]].strftime("%Y-%m-%d")
    return P[P.code != "NONE"][["row", "sym", "d", "code"]].reset_index(drop=True)


def compute(st, paths, since=None) -> pd.DataFrame:
    N = st.N; tid = np.asarray(st.tid); buf = np.zeros(N, bool); out = []
    for tf in ("1w", "1m"):
        P = period_codes(st, paths, tf)
        if since:
            P = P[P.d >= since].reset_index(drop=True)
        arrow = np.full(len(P), "", dtype=object); score = np.zeros(len(P), np.int16); up = np.zeros(len(P), np.int16); dn = np.zeros(len(P), np.int16)
        for code, R in RULES["tf"].get(tf, {}).items():
            k = np.flatnonzero(P.code.to_numpy() == code)
            if not len(k):
                continue
            ev = P.row.to_numpy(np.int64)[k]
            prevs = []
            for j in range(1, 6):
                i2 = ev - j; ok = i2 >= 0; i3 = np.where(ok, i2, 0); prevs.append((i3, ok & (tid[i3] == tid[ev])))
            u = np.zeros(len(ev), np.int16); d_ = np.zeros(len(ev), np.int16)
            for f in R["families"]:
                pres = np.zeros(len(ev), bool)
                for nm, win in f["members"]:
                    if nm.startswith(("P:", "C:")):
                        a, v = nm.split("="); pres |= np.asarray(st.dense_arr(a))[ev] == int(v); continue
                    if nm not in st.idx:
                        continue
                    rows = st.atom_rows(nm); buf[rows] = True; h = buf[ev]
                    if win != "t":
                        h = h.copy()
                        for i3, okk in prevs:
                            h |= okk & buf[i3]
                    buf[rows] = False; pres |= h
                if f["sign"] > 0:
                    u += pres
                else:
                    d_ += pres
            sc = u - d_
            # user 2026-12-02: one family is enough on W / M — ↑ at score >= 1, ↑↑ at >= 2 (the research rule); the UI draws the count
            arrow[k] = np.where((sc >= 1) & ("up" in R["show"]), "up", np.where((sc <= -1) & ("dn" in R["show"]), "dn", ""))
            score[k] = sc; up[k] = u; dn[k] = d_
        out.append(pd.DataFrame({"row": P.row.to_numpy(), "ticker": P.sym.str.split("~").str[0].to_numpy(), "date": P.d.to_numpy(), "tf": tf,
                                 "code": P.code.to_numpy(), "arrow": arrow, "score": score, "n_up": up, "n_dn": dn}))
    return pd.concat(out, ignore_index=True)


def build(since: str = "2018-01-01") -> None:
    import sys
    import time
    sys.path.insert(0, HERE)
    from analytics import paths
    from analytics.engine import Store
    t0 = time.time()
    A = compute(Store.get(), paths, since)
    tmp = STORE + ".tmp"; A.drop(columns=["row"]).to_parquet(tmp, index=False); os.replace(tmp, STORE)
    s = {tf: f"{int((g.arrow != '').sum())} arrows / {len(g)} bars, last {g.date.max()}" for tf, g in A.groupby("tf")}
    print(f"tz arrows TF: {s} since {since} · {time.time() - t0:.0f}s")


def attach_bars(result: list, ticker: str) -> None:
    if not os.path.exists(STORE):
        return
    import duckdb
    with duckdb.connect() as cc:                          # own connection (never the shared default)
        rows = cc.execute(f"SELECT date, tf, code, arrow, score, n_up, n_dn FROM '{STORE}' WHERE ticker = ?", [ticker.upper()]).fetchall()
    m = {(str(d)[:10], tf): (c, a, s, u, n) for d, tf, c, a, s, u, n in rows}
    for b in result:
        dd = str(b.get("date"))[:10]
        for tf, k in (("1w", "tzw"), ("1m", "tzm")):
            v = m.get((dd, tf))
            if v:
                b[k] = v[0]; b[f"{k}_score"] = int(v[2]); b[f"{k}_n"] = [int(v[3]), int(v[4])]
                if v[1]:
                    b[f"{k}_arrow"] = v[1]


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "build":
        build(sys.argv[2] if len(sys.argv) > 2 else "2018-01-01")
