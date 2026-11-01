"""STATE_RETEST_V1 — the sealed run (SPEC.md, f31727e). One run."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21, block_bound, day_bound                                   # noqa: E402
APP = "/Users/sachoki/Desktop/sachoki-desktop/data"
ALPHA = 0.05 / 40
STATES = ("BULL_LO", "BULL_HI", "BEAR_LO", "BEAR_HI")
WIN = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; tk = b.tk; o, h, l, c = b.o, b.h, b.l, b.c
U = b.ok & np.isfinite(A2); idx_all = np.arange(n)
WI = np.full(n, -1, np.int8)
for wi, (w, r) in enumerate(WIN.items()):
    WI[b.in_window(idx_all, *r)] = wi
log("Book21 eligible", int(U.sum()))

# ---- SPY state per session (t-1), identical to REGIME_STYLE_V1
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute(f"ATTACH '{APP}/studio_analytics.duckdb' AS p (READ_ONLY)")
S = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM h.bars WHERE ticker='SPY' AND date<='2021-12-31'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
P = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM p.bars WHERE ticker='SPY'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
ov = S.merge(P, on="d", suffixes=("_h", "_p")); scale = float((ov.close_h / ov.close_p).median())
spy = pd.concat([S.set_index("d").close, (P[P.d >= "2022-01-01"].set_index("d").close * scale)]).sort_index()
days = np.unique(D); ND = len(days); sp_ = spy.reindex(days).ffill()
ema = sp_.ewm(span=200, adjust=False, min_periods=120).mean()
lr = np.log(sp_).diff(); rv = lr.rolling(20).std() * np.sqrt(252); rvmed = rv.rolling(252, min_periods=200).median()
bull_t = (sp_ > ema).shift(1).fillna(False).astype(bool).to_numpy(); hi_t = (rv > rvmed).shift(1).fillna(False).astype(bool).to_numpy()
known = (ema.notna() & rvmed.notna()).shift(1, fill_value=False).to_numpy()
ST_D = np.where(~known, -1, np.where(bull_t, 0, 2) + np.where(hi_t, 1, 0)).astype(np.int64)   # 0 BULL_LO 1 BULL_HI 2 BEAR_LO 3 BEAR_HI
DI = np.searchsorted(days, D)
log("state days", {s: int((ST_D == i).sum()) for i, s in enumerate(STATES)}, "unknown", int((ST_D < 0).sum()))

# ---- signals
SIG, cov = {}, {}
for src, pth in (("v1", f"{RO}/edge_hist_v1/fires.parquet"), ("v2", f"{RO}/edge_hist_v2/fires.parquet")):
    F = pd.read_parquet(pth); fi = b.rows_of("sym", F.ticker.to_numpy(), F.d.astype(str).str[:10].to_numpy())
    cov[src] = {"fires": int(len(F)), "matched": int((fi >= 0).sum()), "eligible": int(((fi >= 0) & U[np.maximum(fi, 0)]).sum())}
    for su, g in F.assign(fi=fi).groupby("setup"):
        x = g.fi.to_numpy(); x = np.unique(x[x >= 0]); SIG[f"{src}:{su}"] = x[U[x]]
    del F
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, open o, high hi, low lo, close cl"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2003-12-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) WHERE code IS NOT NULL""").fetchdf()
con.close()
fi = b.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
shp = k & (np.abs(X.cl.to_numpy() / X.o.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(X.hi.to_numpy() / X.lo.to_numpy() - h[j] / l[j]) < 1e-3)
cov["tz"] = {"rows": int(len(X)), "matched": int(k.sum()), "shape_ok": int(shp.sum())}
CODE = np.full(n, "", dtype=object); CODE[fi[shp]] = X.code.to_numpy()[shp]; del X; CODE = CODE.astype("U4")
for cd in "T1 T1G T2 T2G T3 T4 T5 T6 T9 T10 T11 T12 Z1 Z1G Z2 Z2G Z3 Z4 Z5 Z6 Z7 Z9 Z10 Z11 Z12".split():
    SIG[cd] = np.flatnonzero(U & (CODE == cd))
del CODE
names = list(SIG); NS = len(names)
log("signals", NS, "coverage", cov)
assert NS == 132, NS

# ---- day-level sums per signal × window (MINE, VERIFY, HOLDOUT)
SUMS = np.zeros((3, NS, ND)); CNTS = np.zeros((3, NS, ND))
for si, nm in enumerate(names):
    x = SIG[nm]
    for wi in range(3):
        m = x[WI[x] == wi]
        SUMS[wi, si] = np.bincount(DI[m], A2[m], ND); CNTS[wi, si] = np.bincount(DI[m], None, ND)


def state_tab(st):
    """→ sums/counts (3, NS, 4) per window × signal × state for a day→state vector."""
    Oh = np.zeros((ND, 4)); ok = st >= 0; Oh[np.flatnonzero(ok), st[ok]] = 1
    return SUMS @ Oh, CNTS @ Oh


def t0_stat(st):
    s, cn = state_tab(st); ts, tc = s.sum(2, keepdims=True), cn.sum(2, keepdims=True)
    mi = s / np.where(cn > 0, cn, np.nan); mo = (ts - s) / np.where(tc - cn > 0, tc - cn, np.nan)
    d = mi - mo; el = (cn[0] >= 100) & (tc[0] - cn[0] >= 100) & (cn[1] >= 100) & (tc[1] - cn[1] >= 100)
    sel = el & (np.abs(d[0]) >= 0.5)
    rep = np.sign(d[1][sel]) == np.sign(d[0][sel])
    return (float(rep.mean()) if sel.sum() else np.nan), int(sel.sum()), int(el.sum()), d, sel


rng = np.random.default_rng(20261124)
R, nsel, nel, d_real, sel_real = t0_stat(ST_D)
plac = []
for _ in range(500):
    r_, ns_, _, _, _ = t0_stat(np.roll(ST_D, int(rng.integers(252, ND - 252))))
    plac.append((r_, ns_))
pr = np.array([p[0] for p in plac], float); pn = np.array([p[1] for p in plac])
p95 = float(np.nanpercentile(pr, 95)); stop = (not np.isfinite(R)) or R <= p95 or nsel < 10
res = {"spec": "SPEC.md (f31727e)", "protocol": b.protocol, "coverage": cov, "n_signals": NS,
       "state_days": {s: int((ST_D == i).sum()) for i, s in enumerate(STATES)},
       "T0": {"eligible_cells": nel, "selected_cells": nsel, "replication_rate": round(R, 3), "placebo_mean": round(float(np.nanmean(pr)), 3),
              "placebo_p95": round(p95, 3), "placebo_p_value": round(float((pr >= R).mean()), 4), "placebo_selected_median": int(np.median(pn)),
              "selected_by_state": {s: int(sel_real[:, i].sum()) for i, s in enumerate(STATES)},
              "replication_by_state": {s: (round(float((np.sign(d_real[1][:, i][sel_real[:, i]]) == np.sign(d_real[0][:, i][sel_real[:, i]])).mean()), 3) if sel_real[:, i].any() else None) for i, s in enumerate(STATES)},
              "STOP": bool(stop), "verdict": "STOP" if stop else "PASS"}}
log("T0", res["T0"])

# ---- descriptive table 132 × 4 × 3 (+ out-of-state contrast) and state baselines
s, cn = state_tab(ST_D); ts, tc = s.sum(2, keepdims=True), cn.sum(2, keepdims=True)
mi = s / np.where(cn > 0, cn, np.nan); mo = (ts - s) / np.where(tc - cn > 0, tc - cn, np.nan)
rows = []
for si, nm in enumerate(names):
    for i, stt in enumerate(STATES):
        r_ = {"signal": nm, "state": stt}
        for wi, w in enumerate(WIN):
            r_[f"{w}_A2"] = None if not np.isfinite(mi[wi, si, i]) else round(float(mi[wi, si, i]), 3)
            r_[f"{w}_n"] = int(cn[wi, si, i]); r_[f"{w}_days"] = int(((CNTS[wi, si] > 0) & (ST_D == i)).sum())
            r_[f"{w}_d_vs_out"] = None if not np.isfinite(mi[wi, si, i] - mo[wi, si, i]) else round(float(mi[wi, si, i] - mo[wi, si, i]), 3)
        rows.append(r_)
TAB = pd.DataFrame(rows); TAB.to_parquet(f"{H}/table.parquet")
stu = ST_D[DI]
res["state_baseline_all_bars"] = {stt: {w: round(float(A2[U & (stu == i) & (WI == wi)].mean()), 3) for wi, w in enumerate(WIN)} for i, stt in enumerate(STATES)}
res["signal_pooled_A2"] = {nm: {w: (round(float(SUMS[wi, si].sum() / CNTS[wi, si].sum()), 3) if CNTS[wi, si].sum() else None) for wi, w in enumerate(WIN)} for si, nm in enumerate(names)}

# ---- main
res["main"] = {"run": not stop, "cells": []}
if not stop:
    cand = []
    for si, nm in enumerate(names):
        x = SIG[nm]; xs = stu[x]
        for i, stt in enumerate(STATES):
            m = x[(xs == i) & (WI[x] == 0)]
            if len(m) < 200: continue
            nd_, nt_ = len(np.unique(D[m])), len(np.unique(tk[m]))
            if nd_ < 100 or nt_ < 50: continue
            mean = float(A2[m].mean()); dm = pd.Series(A2[m]).groupby(D[m]).mean()
            tval = mean / (dm.std(ddof=1) / np.sqrt(len(dm)))
            if abs(mean) >= 0.5: cand.append((nm, si, i, stt, mean, tval, len(m), nd_, nt_))
    pos = sorted([q for q in cand if q[4] > 0], key=lambda q: -q[5])[:20]
    neg = sorted([q for q in cand if q[4] < 0], key=lambda q: q[5])[:20]
    res["main"]["candidates"] = {"pos": sum(1 for q in cand if q[4] > 0), "neg": sum(1 for q in cand if q[4] < 0)}
    Q = np.char.add(np.char.add(D.astype("U4"), "Q"), ((pd.Series(D).str[5:7].astype(int) - 1) // 3 + 1).astype(str).to_numpy().astype("U1"))
    for side, lst in ((+1, pos), (-1, neg)):
        for nm, si, i, stt, mean, tval, nm_, nd_, nt_ in lst:
            x = SIG[nm]; xs = stu[x]
            v = x[(xs == i) & (WI[x] == 1)]; hd = x[(xs == i) & (WI[x] == 2)]
            cell = {"signal": nm, "state": stt, "side": side, "MINE": {"A2": round(mean, 3), "t": round(float(tval), 2), "n": nm_, "days": nd_, "tickers": nt_}}
            if len(v) < 20:
                cell.update({"VERIFY": {"n": int(len(v))}, "verdict": "NULL"}); res["main"]["cells"].append(cell); continue
            vm = float(A2[v].mean()); nd_v, nt_v = len(np.unique(D[v])), len(np.unique(tk[v]))
            bb = block_bound(A2[v], D[v], ALPHA, side=side); db = day_bound(A2[v], D[v], ALPHA, side=side)
            q = pd.Series(A2[v]).groupby(Q[v]).agg(["sum", "count"]); q = q[q["count"] >= 20]
            qm = q["sum"] / q["count"]; qshare = float((side * qm > 0).mean()) if len(qm) else 0.0
            rs = (side * q["sum"]).clip(lower=0); mxs = float(rs.max() / rs.sum()) if rs.sum() > 0 else 1.0
            out_v = x[(xs != i) & (xs >= 0) & (WI[x] == 1)]
            sup = side * vm >= 0.5 and side * bb > 0 and qshare >= 0.6 and mxs <= 0.25 and nd_v >= 100 and nt_v >= 50
            weak = side * vm >= 0.3 and side * db > 0
            cell["VERIFY"] = {"A2": round(vm, 3), "n": int(len(v)), "days": nd_v, "tickers": nt_v, "block_bound": round(bb, 3), "day_bound": round(db, 3),
                              "quarters": int(len(qm)), "quarter_share_right": round(qshare, 3), "max_quarter_share": round(mxs, 3),
                              "out_of_state_A2": round(float(A2[out_v].mean()), 3) if len(out_v) else None,
                              "price_bands": {bl: (round(float(A2[v[b.band[v] == bnd]].mean()), 3) if (b.band[v] == bnd).sum() >= 30 else None) for bnd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89"))}}
            cell["HOLDOUT"] = {"A2": round(float(A2[hd].mean()), 3) if len(hd) else None, "n": int(len(hd))}
            cell["verdict"] = "SUPPORTED" if sup else ("WEAK" if weak else "NULL")
            res["main"]["cells"].append(cell)
            log(side, nm, stt, cell["verdict"], "MINE", round(mean, 2), "VER", round(vm, 2), "bb", round(bb, 2), "q", round(qshare, 2), "H", cell["HOLDOUT"]["A2"])
    res["main"]["tally"] = pd.Series([z["verdict"] for z in res["main"]["cells"]]).value_counts().to_dict()
    log("tally", res["main"]["tally"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
