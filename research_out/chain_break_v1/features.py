"""CHAIN_BREAK_V1 — features only, NO outcome is read (no R2 / A2 / M / forward column is touched).
usage (repo root):  nice -n 10 backend/.venv/bin/python research_out/chain_break_v1/features.py 1d|1w|validate|summary

1d — ▭ boxes = ai_journal.structure.box_causal (bases.track_causal, BOX_CFG, causal) run on every Book21 chain's full 1D history
     (frame atr_14), exactly the detector of the Superchart 🧩 STRUCT row. Every box left UP (b["exit"], close > ceiling + ½ATR,
     the bar it happens) gets its chain step count n, trend and net from ai_journal.structure.box_chains (CHAIN_OV 0.33,
     CHAIN_SAME 0.8, CHAIN_GAP 20, trend ±0.5 box height — the app's rule; CHAIN_MIN is set to 1 here only so box_chains lists
     n for EVERY exit: the step count itself does not depend on CHAIN_MIN). An event = such an exit bar on a liquid-500 day
     (point-in-time top 500 Book21-eligible names by close × avg_vol_20d).  → data/events_1d.parquet (+ events_all_1d for validate)
1w — the same on weekly bars built from the chain's daily rows (week = Saturday..Friday; open first, high max, low min, close
     last; ATR = Wilder 14 on the weekly bars; same detector parameters in bars, as the app's 1W pass). The event is stamped on
     the LAST session of the week (known at that close; Book21 enters at the next open = the next week's first session) and
     needs a liquid-500 day there.  → data/events_1w.parquet
validate — 2024-01-01..2026-10-28 agreement of the 1D / 1W chain up-exits (n ≥ 3) with the app's nightly store
     data/struct_chain.parquet (Studio DB, history from 2021-05 / 2021-06), by (sym, date) / (sym, week).  → data/validate.json
summary — feature-only counts per window and arm (for the spec's honesty section).  → data/summary.json"""
import os, sys, time, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import multiprocessing as mp  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
import ai_journal.structure as S  # noqa: E402
from ai_journal.structure import box_causal, box_chains, BOX_COOL  # noqa: E402

S.CHAIN_MIN = 1          # list n / trend for every exit (see docstring); the app keeps 3
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
NW = int(os.environ.get("WORKERS", 6))
FIRST, LAST = "2004-01-02", "2026-10-28"
COLS = ["i", "n", "trend", "net", "hpct", "blen", "marked"]
WIN = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "DESC": ("2022-01-03", LAST)}


def wilder_atr(h, l, c, n=14):
    pc = np.r_[np.nan, c[:-1]]
    tr = np.nanmax(np.c_[h - l, np.abs(h - pc), np.abs(l - pc)], axis=1)
    return pd.Series(tr).ewm(alpha=1 / n, adjust=False, min_periods=n).mean().to_numpy()


def up_exits(h, l, c, atr):
    """every UP box exit → (bar i, chain n, trend, net, box height % of floor, bars from box start to exit, marked = survives the
    app's BOX_COOL rule: no marked same-direction box exit in the previous 20 bars)."""
    bs, _ = box_causal(h, l, c, atr)
    by_exit = {b["exit"][0]: b for b in bs if b["exit"]}
    ev, _ = box_chains(bs)
    last = {"up": -10 ** 9, "down": -10 ** 9}; out = []
    for e in ev:                                         # sorted by bar
        if e["ev"] != "exit":
            continue
        marked = e["i"] - last[e["dir"]] > BOX_COOL
        if marked:
            last[e["dir"]] = e["i"]
        if e["dir"] != "up":
            continue
        r = by_exit[e["i"]]["rep"]
        out.append((int(e["i"]), int(e["n"]), e["trend"], float(e["net"]), float((r["ceil"] - r["floor"]) / max(r["floor"], 1e-9) * 100),
                    int(e["i"] - r["s"]), bool(marked)))
    return out


G = {}


def _one_1d(se):
    s, e = se
    if e - s < 60:
        return []
    return [(s + x[0],) + x[1:] for x in up_exits(G["h"][s:e], G["l"][s:e], G["c"][s:e], G["atr"][s:e])]


def _one_1w(se):
    s, e = se
    wk = (G["dn"][s:e] - 2) // 7                          # Saturday..Friday weeks (day 0 = Thu 1970-01-01)
    st = np.r_[0, np.flatnonzero(np.diff(wk)) + 1]; en = np.r_[st[1:], e - s]
    if len(st) < 60:
        return []
    h = np.fmax.reduceat(G["h"][s:e], st); l = np.fmin.reduceat(G["l"][s:e], st); c = G["c"][s:e][en - 1]
    return [(s + int(en[x[0]]) - 1,) + x[1:] for x in up_exits(h, l, c, wilder_atr(h, l, c))]


def _book():
    from book2 import Book21
    bk = Book21(first=FIRST, last=LAST)
    dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy()
    L5 = bk.ok & (rk <= 500)
    log("frame", bk.n, "ok", int(bk.ok.sum()), "liquid-500 rows", int(L5.sum()), "days", len(np.unique(bk.D[L5])))
    return bk, L5


def stage(tf):
    bk, L5 = _book(); B = bk.B
    G.update(h=bk.h, l=bk.l, c=bk.c, atr=B.atr_14.to_numpy(float))
    if tf == "1w":
        G["dn"] = pd.to_datetime(pd.Series(bk.D)).to_numpy().astype("datetime64[D]").astype(np.int64)
    starts = bk.starts; ends = np.r_[starts[1:], bk.n]
    wset = set(np.unique(bk.tk[L5]))
    se = [(int(s), int(e)) for s, e in zip(starts, ends) if bk.tk[s] in wset]
    log(tf, "chains with a liquid-500 day", len(se), "bars", sum(e - s for s, e in se))
    out = []
    with mp.get_context("fork").Pool(NW) as pool:
        for i, r in enumerate(pool.imap_unordered(_one_1d if tf == "1d" else _one_1w, se, chunksize=4)):
            out += r
            if i % 500 == 0:
                log(tf, "chains", i, "up exits", len(out))
    U = pd.DataFrame(out, columns=["row"] + COLS[1:]).sort_values("row").reset_index(drop=True)
    r = U.row.to_numpy()
    U["l5"] = L5[r]; U["ticker"] = bk.tk[r]; U["series"] = B.series.to_numpy()[r]; U["sym"] = B.sym.to_numpy()[r]; U["d"] = bk.D[r]
    U["tf"] = tf
    if tf == "1d":
        U.to_parquet(f"{H}/data/events_all_1d.parquet", index=False)
    E = U[U.l5].drop(columns="l5").reset_index(drop=True)
    E.to_parquet(f"{H}/data/events_{tf}.parquet", index=False)
    ch = E.n >= 3
    log(tf, "up exits (all chains)", len(U), "on liquid-500 days", len(E), "tickers", E.ticker.nunique(),
        "chain≥3 share", round(ch.mean(), 3), "↗ chain≥3 share", round((ch & (E.trend == "up")).mean(), 3))
    log(tf, "n", E.n.clip(upper=6).value_counts().sort_index().to_dict(), "trend|chain", E[ch].trend.value_counts().to_dict())
    log(tf, "by year", E.d.str[:4].value_counts().sort_index().to_dict())


def stage_summary():
    out = {}
    for tf in ("1d", "1w"):
        f = f"{H}/data/events_{tf}.parquet"
        if not os.path.exists(f):
            continue
        E = pd.read_parquet(f); o = {}
        for w, (lo, hi) in WIN.items():
            x = E[(E.d >= lo) & (E.d <= hi)]
            arms = {"chain>=3": x.n >= 3, "up_chain>=3": (x.n >= 3) & (x.trend == "up"), "base n<=2": x.n <= 2}
            o[w] = {"up_exits": int(len(x)), "chain_share": round(float((x.n >= 3).mean()), 3) if len(x) else None,
                    **{a: {"n": int(m.sum()), "days": int(x.d[m].nunique()), "tickers": int(x.ticker[m].nunique())} for a, m in arms.items()}}
        o["marked_share"] = round(float(E.marked.mean()), 3)
        o["hpct_median"] = round(float(E.hpct.median()), 1); o["blen_median"] = int(E.blen.median())
        out[tf] = o
        log(tf, json.dumps(o, ensure_ascii=False))
    json.dump(out, open(f"{H}/data/summary.json", "w"), indent=1, ensure_ascii=False)


def stage_validate():
    st = pd.read_parquet(f"{ROOT}/data/struct_chain.parquet")
    st = st[(st.ev == "exit") & (st.dir == "up") & (st.n >= 3)]
    lo, hi = "2024-01-01", LAST; rep = {}
    for tf in ("1d", "1w"):
        f = f"{H}/data/events_all_1d.parquet" if tf == "1d" else f"{H}/data/events_1w.parquet"
        if not os.path.exists(f):
            continue
        E = pd.read_parquet(f); E = E[(E.d >= lo) & (E.d <= hi)]
        s = st[st.tf == tf].copy()
        syms = set(E.sym.astype(str))
        mine = E[E.n >= 3]
        if tf == "1d":
            s = s[(s.date >= lo) & (s.date <= hi) & s.ticker.isin(syms)]
            key_s = set(zip(s.ticker, s.date)); key_m = set(zip(mine.sym.astype(str), mine.d)); best = 0
        else:
            dn = lambda d: pd.to_datetime(pd.Series(d)).to_numpy().astype("datetime64[D]").astype(np.int64)
            km = set(zip(mine.sym.astype(str), (dn(mine.d) - 2) // 7))
            s = s[(s.date >= lo) & (s.date <= hi) & s.ticker.isin(syms)]
            cand = {sh: set(zip(s.ticker, (dn(s.date) + sh - 2) // 7)) for sh in (0, -7)}
            best = max(cand, key=lambda k: len(cand[k] & km)); key_s, key_m = cand[best], km
        both = key_s & key_m
        rep[tf] = {"window": [lo, hi], "store_events": len(key_s), "study_events": len(key_m), "both": len(both),
                   "store_found_in_study": round(len(both) / max(len(key_s), 1), 3), "study_found_in_store": round(len(both) / max(len(key_m), 1), 3),
                   "week_shift_days": int(best) if tf == "1w" else None,
                   "note": "study runs on the chain's full stitched history, the store on the Studio DB from 2021-05 (1D) / 2021-06 (1W): chains that started before the store's history and price-basis differences cause the gap"}
        log("validate", tf, rep[tf])
    json.dump(rep, open(f"{H}/data/validate.json", "w"), indent=1)


if __name__ == "__main__":
    a = sys.argv[1]
    {"1d": lambda: stage("1d"), "1w": lambda: stage("1w"), "validate": stage_validate, "summary": stage_summary}[a]()
    log("done", a)
