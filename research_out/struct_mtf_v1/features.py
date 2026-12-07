"""STRUCT_MTF_V1 — features only, NO outcome is read (no R2 / A2 / M / forward column is touched).
usage (repo root):  nice -n 10 backend/.venv/bin/python research_out/struct_mtf_v1/features.py 1d|1h|15m|validate

1d   — 🧩 STRUCT v2 (ai_journal.structure: box_causal ▭, tri_causal △ at TRI_TOUCH, tl_lines ╲) run causally on every Book21
       chain's 1D bars (full chain history, atr_14 of the frame). A 1D event = a bar with an UP break of any kind (= a 🧩↑ mark on the
       Superchart) on a liquid-500 day (point-in-time top 500 Book21-eligible names by close × avg_vol_20d).  → data/events_1d.parquet
1h / 15m — the SAME three detectors with the SAME bar-count parameters on the series' intraday bars:
       2004-2021: hist_1d/intraday/{tf}/<series>.parquet (UTC; day = UTC date = ET session date);
       2022+    : massive/bars_from_1m/{tf}/<sym>.parquet (descriptive era only).
       Each intraday day is rescaled to the 1D basis (× 1D close / last intraday close of that day) so a corporate-action seam in the
       intraday store cannot make a fake break. ATR for ▭ / △ = Wilder 14 on the intraday bars (╲ computes its own, as on 1D).
       The detectors run on merged windows [event day − WU sessions, event day] (WU = 60 for 1H = 420 bars, 20 for 15m = 520 bars,
       both > the 300-bar box limit); `validate` measures agreement with a full-history run.
       confirm_{tf} = an intraday UP break on any bar of the event day t or of the previous 1D session (known at t's close).
       known_{tf}   = the intraday file has bars on t and on the previous session and ≥ WU sessions of warm-up before t.
       → data/conf_{tf}.parquet (row, known, confirm, n_up, kinds)"""
import os, sys, time, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import multiprocessing as mp  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from ai_journal.structure import box_causal, tri_causal, tl_lines, TRI_TOUCH  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
IDIR = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday"
MDIR = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m"
WU = {"1h": 60, "15m": 20}
NW = int(os.environ.get("WORKERS", 6))
FIRST, LAST = "2004-01-02", "2026-10-28"


def up_breaks(h, l, c, atr):
    """{bar index: set of kinds} of every UP break (= the bars carrying a 🧩↑ mark)."""
    out = {}
    _, bx = box_causal(h, l, c, atr)
    _, tb = tri_causal(h, l, c, atr, min_touch=TRI_TOUCH)
    _, tlb = tl_lines(list(range(len(c))), h, l, c)
    for e in list(bx) + list(tb) + list(tlb):
        if e["dir"] == "up":
            out.setdefault(int(e["i"]), set()).add(e["kind"])
    return out


def wilder_atr(h, l, c, n=14):
    pc = np.r_[np.nan, c[:-1]]
    tr = np.nanmax(np.c_[h - l, np.abs(h - pc), np.abs(l - pc)], axis=1)
    return pd.Series(tr).ewm(alpha=1 / n, adjust=False, min_periods=n).mean().to_numpy()


# ───────────────────────────── 1D ─────────────────────────────
G = {}


def _one_chain(se):
    s, e = se
    h, l, c, a = G["h"][s:e], G["l"][s:e], G["c"][s:e], G["atr"][s:e]
    if e - s < 60:
        return []
    ub = up_breaks(h, l, c, a)
    return [(s + i, ",".join(sorted(ks))) for i, ks in ub.items()]


def stage_1d():
    from book2 import Book21
    bk = Book21(first=FIRST, last=LAST)
    B = bk.B
    dv = bk.c * B.avg_vol_20d.to_numpy(float)
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy()
    L5 = bk.ok & (rk <= 500)
    log("frame", bk.n, "ok", int(bk.ok.sum()), "liquid-500 rows", int(L5.sum()), "days", len(np.unique(bk.D[L5])))
    G.update(h=bk.h, l=bk.l, c=bk.c, atr=B.atr_14.to_numpy(float))
    starts = bk.starts; ends = np.r_[starts[1:], bk.n]
    want = np.unique(bk.tk[L5]); wset = set(want)
    se = [(int(s), int(e)) for s, e in zip(starts, ends) if bk.tk[s] in wset]
    log("chains with a liquid-500 day", len(se), "bars", sum(e - s for s, e in se))
    out = []
    with mp.get_context("fork").Pool(NW) as pool:
        for i, r in enumerate(pool.imap_unordered(_one_chain, se, chunksize=4)):
            out += r
            if i % 250 == 0:
                log("chains", i, "up-break bars", len(out))
    U = pd.DataFrame(out, columns=["row", "kinds"])
    U = U[L5[U.row.to_numpy()]].sort_values("row").reset_index(drop=True)
    r = U.row.to_numpy()
    same = (r > 0) & (bk.tk[np.maximum(r - 1, 0)] == bk.tk[r])
    U["ticker"] = bk.tk[r]; U["series"] = B.series.to_numpy()[r]; U["sym"] = B.sym.to_numpy()[r]; U["d"] = bk.D[r]
    U["prev_d"] = np.where(same, bk.D[np.maximum(r - 1, 0)], None)
    U.to_parquet(f"{H}/data/events_1d.parquet", index=False)
    yr = U.d.str[:4].value_counts().sort_index()
    log("1D up events on liquid-500 days", len(U), "tickers", U.ticker.nunique(), "share of L5 rows", round(len(U) / L5.sum(), 4))
    log("kinds", U.kinds.value_counts().head(8).to_dict()); log("by year", yr.to_dict())
    # 1D close per (series, day) and (sym, day) for the intraday rescale
    m = np.isin(bk.tk, want)
    pd.DataFrame({"series": B.series.to_numpy()[m], "sym": B.sym.to_numpy()[m], "d": bk.D[m], "c": bk.c[m]}).to_parquet(f"{H}/data/close_1d.parquet", index=False)


# ───────────────────────────── intraday ─────────────────────────────
def _load_intraday(tf, key, era):
    if era == "hist":
        f = f"{IDIR}/{tf}/{key}.parquet"
        if not os.path.exists(f):
            return None
        a = pd.read_parquet(f, columns=["date", "open", "high", "low", "close"])
        a["day"] = a.date.dt.strftime("%Y-%m-%d")
        a = a.sort_values("date")
    else:
        f = f"{MDIR}/{tf}/{key}.parquet"
        if not os.path.exists(f):
            return None
        a = pd.read_parquet(f, columns=["day", "b", "open", "high", "low", "close"]).sort_values(["day", "b"])
    return a.reset_index(drop=True)


def _intraday_group(job):
    """job = (tf, era, key, events [(row, d, prev_d)], {day: 1D close}, full) → [(row, known, confirm, n_up, kinds)] + rescale stats."""
    tf, era, key, ev, c1d, full = job
    if c1d is None:
        c1d = _c1d(era, key)
    a = _load_intraday(tf, key, era)
    res = []
    if a is None or a.empty:
        return [(r, False, False, 0, "") for r, _, _ in ev], (0, 0)
    a = a[a.day.isin(c1d.keys())].reset_index(drop=True)
    if a.empty:
        return [(r, False, False, 0, "") for r, _, _ in ev], (0, 0)
    last_c = a.groupby("day").close.last()
    f = pd.Series({d: c1d[d] for d in last_c.index}) / last_c
    fx = a.day.map(f).to_numpy(float)
    for k in ("open", "high", "low", "close"):
        a[k] = a[k].to_numpy(float) * fx
    days = last_c.index.to_numpy()                      # sorted session days present
    dpos = {d: i for i, d in enumerate(days)}
    bar_day = a.day.map(dpos).to_numpy()
    day_first = np.searchsorted(bar_day, np.arange(len(days)), "left"); day_last = np.searchsorted(bar_day, np.arange(len(days)), "right")
    wu = WU[tf]
    # merged windows of session indices
    want = sorted({dpos[d] for _, d, _ in ev if d in dpos})
    if full:
        wins = [(0, len(days) - 1)] if len(days) else []
    else:
        wins = []
        for j in want:
            lo = max(0, j - wu)
            if wins and lo <= wins[-1][1] + 1:
                wins[-1] = (wins[-1][0], j)
            else:
                wins.append((lo, j))
    upday = {}                                           # session index → set of kinds with an up break that day
    for lo, hi in wins:
        b0, b1 = day_first[lo], day_last[hi]
        h, l, c = (a[k].to_numpy(float)[b0:b1] for k in ("high", "low", "close"))
        if len(c) < 60:
            continue
        ub = up_breaks(h, l, c, wilder_atr(h, l, c))
        for i, ks in ub.items():
            upday.setdefault(int(bar_day[b0 + i]), set()).update(ks)
    for r, d, pd_ in ev:
        j = dpos.get(d); jp = dpos.get(pd_) if pd_ is not None else None
        known = j is not None and jp is not None and jp == j - 1 and j >= wu
        ks = (upday.get(j, set()) | upday.get(jp, set())) if known else set()
        nup = (len(upday.get(j, ())) > 0) + (len(upday.get(jp, ())) > 0) if known else 0
        res.append((r, bool(known), bool(known and len(ks) > 0), int(nup), ",".join(sorted(ks))))
    dev = np.abs(f.to_numpy() - 1)
    return res, (int((dev > 0.02).sum()), int(len(dev)))


CG = {}


def _c1d(era, key):
    """{day: 1D close} for a series (hist era) or a sym (2022+), from the fork-inherited close table (categoricals: light)."""
    C = CG["C"]; ix = CG["by_series" if era == "hist" else "by_sym"].get(key)
    if ix is None:
        return {}
    g = C.iloc[ix]
    if era != "hist":
        g = g[g.d.astype(str) >= "2021-06-01"]
    return dict(zip(g.d.astype(str), g.c.to_numpy(float)))


def _jobs(tf, E, full=False, only=None):
    jobs = []
    hist = E[E.d <= "2021-12-31"]; new = E[E.d >= "2022-01-03"]
    for s, g in hist.groupby("series"):
        if only is not None and s not in only:
            continue
        jobs.append((tf, "hist", s, list(zip(g.row, g.d, g.prev_d)), None, full))
    for s, g in new.groupby("sym"):
        if only is not None and s not in only:
            continue
        jobs.append((tf, "new", s, list(zip(g.row, g.d, g.prev_d)), None, full))
    jobs.sort(key=lambda j: -len(j[3]))
    return jobs


def _load_closes():
    C = pd.read_parquet(f"{H}/data/close_1d.parquet")
    for k in ("series", "sym", "d"):
        C[k] = C[k].astype("category")
    CG["C"] = C
    CG["by_series"] = C.groupby("series", observed=True).indices
    CG["by_sym"] = C.groupby("sym", observed=True).indices


def stage_intraday(tf):
    E = pd.read_parquet(f"{H}/data/events_1d.parquet"); _load_closes()
    jobs = _jobs(tf, E)
    log(tf, "jobs", len(jobs), "events", len(E))
    out, bad, tot = [], 0, 0
    with mp.get_context("fork").Pool(NW) as pool:
        for i, (r, st) in enumerate(pool.imap_unordered(_intraday_group, jobs, chunksize=1)):
            out += r; bad += st[0]; tot += st[1]
            if i % 200 == 0:
                log(tf, "groups", i, "/", len(jobs), "events", len(out))
    R = pd.DataFrame(out, columns=["row", "known", "confirm", "n_up", "kinds"]).sort_values("row")
    R = E[["row", "ticker", "d"]].merge(R, on="row", how="left", validate="1:1")   # key + date for the contract check
    R.to_parquet(f"{H}/data/conf_{tf}.parquet", index=False)
    R["era"] = np.select([R.d <= "2012-12-31", R.d <= "2021-12-31"], ["2004-12", "2013-21"], "2022-26")
    s = R.groupby("era").agg(n=("row", "size"), known=("known", "mean"), confirm_share_of_known=("confirm", lambda x: x[R.loc[x.index, "known"]].mean()))
    log(tf, "coverage / confirm share by era\n", s.round(3).to_string())
    log(tf, f"rescale: days with |1D/intraday close − 1| > 2 %: {bad} of {tot} ({bad / max(tot, 1):.3%})")


def stage_validate():
    """sliced windows vs one full-history run on random series (features only): agreement of known/confirm on the same events."""
    E = pd.read_parquet(f"{H}/data/events_1d.parquet"); _load_closes()
    rng = np.random.default_rng(20261124)
    hist = E[E.d <= "2021-12-31"]
    ser = hist.series.value_counts(); pick = rng.choice(ser[ser >= 20].index.to_numpy(), 12, replace=False)
    rep = {}
    for tf, k in (("1h", 12), ("15m", 6)):
        only = set(pick[:k])
        js = [j for j in _jobs(tf, hist, full=False, only=only) if j[1] == "hist"]
        jf = [j for j in _jobs(tf, hist, full=True, only=only) if j[1] == "hist"]
        with mp.get_context("fork").Pool(NW) as pool:
            a = [x for r, _ in pool.map(_intraday_group, js) for x in r]
            b = [x for r, _ in pool.map(_intraday_group, jf) for x in r]
        A = pd.DataFrame(a, columns=["row", "known", "confirm", "n_up", "kinds"]).set_index("row")
        Bf = pd.DataFrame(b, columns=["row", "known", "confirm", "n_up", "kinds"]).set_index("row")
        j = A.join(Bf, rsuffix="_full")
        kn = j.known & j.known_full
        rep[tf] = {"series": sorted(only), "events": int(len(j)), "both_known": int(kn.sum()),
                   "confirm_agree": round(float((j.confirm[kn] == j.confirm_full[kn]).mean()), 4),
                   "kinds_agree": round(float((j.kinds[kn] == j.kinds_full[kn]).mean()), 4),
                   "confirm_share_sliced": round(float(j.confirm[kn].mean()), 3), "confirm_share_full": round(float(j.confirm_full[kn].mean()), 3)}
        log("validate", tf, rep[tf])
    json.dump(rep, open(f"{H}/data/validate.json", "w"), indent=1)


if __name__ == "__main__":
    st = sys.argv[1]
    {"1d": stage_1d, "1h": lambda: stage_intraday("1h"), "15m": lambda: stage_intraday("15m"), "validate": stage_validate}[st]()
    log("done", st)
