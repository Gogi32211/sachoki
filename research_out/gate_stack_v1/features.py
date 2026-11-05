"""GATE_STACK_V1 — per-fire gate weights, built WITHOUT outcomes (no A / R is read here).
usage: backend/.venv/bin/python research_out/gate_stack_v1/features.py  → data/fires_A.parquet, data/fires_B.parquet
Per fire: lake row, part, edge id, and for each of the 10 acting gates (veto, mult, applicable) exactly as brain/gates.py decides."""
import os, sys, time, datetime as dt
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); BK = os.path.join(ROOT, "backend")
sys.path.insert(0, BK); os.chdir(BK)
import numpy as np, pandas as pd
import pyarrow.parquet as pq
from analytics.engine import Store
from analytics import paths
from brain import gates as G, registry
import edge_replay as er

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
ACT = ["gate_sub200", "gate_vol_adjacency", "gate_hurst_rough", "gate_pinned", "gate_h1dr", "gate_sector_lag",
       "gate_wk_evidence", "gate_wk_repeat", "gate_rs_dr_default", "gate_s2d_rally"]
GBY = {g.fid: g for g in G.GATES}
st = Store.get(); N = st.N; days = st.days; day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid)
first = np.flatnonzero(np.r_[True, tid[1:] != tid[:-1]]); ends = np.r_[first[1:], N]

# ── bar-derived state for every lake row (same formulas as brain/live._bar_states, on the full chain history) ──
B = pd.read_parquet(paths.BARS, columns=["close", "atr_14"]); c = B.close.to_numpy(float); atr = B.atr_14.to_numpy(float); del B
S = pd.Series(c); g = S.groupby(tid)
E = {k: g.transform(lambda s, k=k: s.ewm(span=k, adjust=False).mean()).to_numpy() for k in (9, 20, 50, 200)}
age = np.arange(N) - np.repeat(first, ends - first)
for k in (9, 20, 50, 200):
    E[k][age < k - 1] = np.nan                                   # live needs len(g) >= span
c20 = g.shift(20).to_numpy(); ret20 = c / c20 - 1; del c20
mx20 = g.transform(lambda s: s.rolling(20).max()).to_numpy(); mn20 = g.transform(lambda s: s.rolling(20).min()).to_numpy()
pinned = ((mx20 - mn20) / c <= 0.03) & (atr / c <= 0.015)
lp = np.log(np.where(c > 0, c, np.nan)); L = pd.Series(lp).groupby(tid)
lags = (1, 2, 4, 8); x = np.log(np.asarray(lags, float)); xc = x - x.mean(); den = float((xc ** 2).sum())
num = np.zeros(N); okh = np.ones(N, bool)
for j, k in enumerate(lags):
    d_ = L.diff(k); sd = d_.groupby(tid).transform(lambda s: s.rolling(60, min_periods=30).std()).to_numpy()
    okh &= np.isfinite(sd) & (sd > 0); num += xc[j] * np.log(np.where(sd > 0, sd, np.nan))
hurst = np.where(okh, np.round(num / den, 3), np.nan)
rs_lake = np.asarray(st.dense_arr("C:rs"))
log("bar state", N)

reg = {e["col"]: e for e in registry.live_edges() if e.get("col")}
rank = {e["id"]: (e.get("tier") == "core", (e.get("stats") or {}).get("median", 0) or 0) for e in registry.live_edges()}


def pick(edge_ids):
    ids = [i for i in edge_ids if i in rank]
    return max(ids, key=lambda i: rank[i]) if ids else ""


def weights(state, edge_id):
    out = {}
    for fid in ACT:
        g_ = GBY[fid]
        exempt = ((fid == "gate_sector_lag" and edge_id in G._LEAD_EXEMPT) or (fid == "gate_rs_dr_default" and edge_id not in G._RSDR_FAMILY)
                  or (fid == "gate_hurst_rough" and edge_id in G._HURST_EXEMPT))
        if exempt:
            out[fid] = (False, 1.0, False); continue
        r = g_.run(state); out[fid] = (r["veto"], r["mult"], r["applicable"])
    return out


def bar_state(r):
    s = {"close": float(c[r]), "month": int(days[day[r]][5:7])}
    for k in (9, 20, 50, 200):
        if np.isfinite(E[k][r]):
            s[f"e{k}"] = float(E[k][r])
    if np.isfinite(ret20[r]):
        s["ret20"] = float(ret20[r])
    if np.isfinite(mx20[r]) and np.isfinite(atr[r]):
        s["pinned"] = bool(pinned[r])
    if np.isfinite(hurst[r]):
        s["hurst"] = float(hurst[r])
    return s


def rows_out(recs, part):
    cols = {"row": [], "part": [], "edge": []}
    for fid in ACT:
        cols[f"{fid}__veto"] = []; cols[f"{fid}__mult"] = []; cols[f"{fid}__app"] = []
    for r, e, w in recs:
        cols["row"].append(r); cols["part"].append(part); cols["edge"].append(e)
        for fid in ACT:
            v, m, a = w[fid]; cols[f"{fid}__veto"].append(v); cols[f"{fid}__mult"].append(m); cols[f"{fid}__app"].append(a)
    return pd.DataFrame(cols)


# ── part A: Brain candidate fires 2021-11 → today, state as live (frame flags + bar state + weekly ctx) ──
code2col = dict(er.DISPLAY_SETUPS)
F = pd.read_parquet(os.path.join(ROOT, "data", "brain_edge_fires.parquet")); F["d"] = F.d.astype(str).str[:10]
F = F[F.d >= "2021-11-01"]
t = pq.read_table(paths.BARS, columns=["sym"], read_dictionary=["sym"]).column("sym").combine_chunks()
syms = np.asarray(t.dictionary.to_pylist(), dtype=object)[np.asarray(t.indices)[first]]
by = {}
for j, s_ in enumerate(syms):
    by.setdefault(str(s_).split("~")[0].upper(), []).append(j)
grp, as_of = er._frame(60, 3_000_000)
log("frame", len(grp), as_of, "fires A", len(F))
WC = pd.read_parquet(os.path.join(ROOT, "data", "weekly_ctx.parquet"))
wcm = {(t_, int(k_)): (e_, c_) for t_, k_, e_, c_ in zip(WC.ticker, WC.k, WC.evw, WC.w_codes)}
FLAGS = (("rs_intact", "rs_intact"), ("conso", "conso"), ("iv_dry", "no_vol_event"), ("supp", "vol_extreme"), ("h1_dr", "h1_dr"),
         ("iv_vspike", "iv_vspike"), ("lead_in_lag", "lead_in_lag"), ("macro_vix_up", "macro_vix_up"), ("adx_trend_up", "adx_trend_up"))
recs = []; miss = 0
for tk, gF in F.groupby("ticker"):
    gfr = grp.get(tk); chains = by.get(str(tk).upper(), [])
    if gfr is None or not chains:
        miss += len(gF); continue
    fpos = {str(d_)[:10]: i for i, d_ in enumerate(gfr["date"])}
    for d_, codes in zip(gF.d, gF.codes):
        di = int(np.searchsorted(days, d_)); row = None
        for j in chains:
            a, b = first[j], ends[j]; k = a + int(np.searchsorted(day[a:b], di))
            if k < b and day[k] == di:
                row = int(k); break
        i = fpos.get(d_)
        if row is None or i is None:
            miss += 1; continue
        s = bar_state(row)
        for col, key in FLAGS:
            if col in gfr.columns:
                v = gfr[col].iat[i]
                if v == v:
                    s[key] = bool(v)
        cs = str(codes).split()
        d0 = dt.date.fromisoformat(d_); y_, w_, _ = (d0 - dt.timedelta(days=d0.weekday() + 7)).isocalendar()
        wr = wcm.get((tk, y_ * 100 + w_))
        if wr is not None:
            if wr[0] == wr[0]:
                s["evw_prev"] = int(wr[0])
            s["wk_repeat"] = bool(set(cs) & set(str(wr[1]).split()))
        e = pick([reg[code2col[x]]["id"] for x in cs if x in code2col and code2col[x] in reg])
        recs.append((row, e, weights(s, e)))
A = rows_out(recs, "A"); A.to_parquet(f"{H}/data/fires_A.parquet", index=False)
log("part A fires", len(A), "unmatched", miss, "edge known", int((A.edge != "").sum()))
del grp

# ── part B: historical Edge fires 2004 → 2021-06, bar-computable gates only (RS from C:rs, h1_dr unknown → False) ──
title2col = dict(er.SETUPS); recs = []; seen = {}
for nm in st.meta["names"]:
    if not nm.startswith("EDGE:"):
        continue
    col = title2col.get(nm[5:]); e = reg[col]["id"] if col in reg else ""
    if not e:
        continue                                                 # only setups that map to a live Brain edge
    rr = st.atom_rows(nm); rr = rr[day[rr] < int(np.searchsorted(days, "2021-07-01"))]
    for r in rr.tolist():
        if r not in seen or (e and rank.get(e, (False, -9)) > rank.get(seen[r], (False, -9))):
            seen[r] = e
log("part B unique fires", len(seen))
for r, e in seen.items():
    s = bar_state(r)
    if rs_lake[r] >= 0:
        s["rs_intact"] = bool(rs_lake[r])
    s["h1_dr"] = False
    recs.append((r, e, weights(s, e)))
Bf = rows_out(recs, "B")
for fid in ("gate_vol_adjacency", "gate_h1dr", "gate_sector_lag", "gate_wk_evidence", "gate_wk_repeat"):
    Bf[f"{fid}__app"] = False; Bf[f"{fid}__veto"] = False; Bf[f"{fid}__mult"] = 1.0       # not computable on 2004-21
Bf.to_parquet(f"{H}/data/fires_B.parquet", index=False)
log("part B fires", len(Bf), "DONE")
