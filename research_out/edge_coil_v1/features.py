"""EDGE_COIL_V1 — features only (no outcome is read). Plan approved 2026-12-16 ("ki, daluqe da gaushvi").
Question: inside existing historical Edge fires (analytics lake atoms EDGE:*, 2004-21), does oscillator compression change the Edge's result?
Compression indicators are IDENTICAL to coil_up_v1/features.py (frozen, sealed 7b730a027e78ab5c): per Book21 chain, causal —
  ampP (daily RSI 20-bar range, expanding own percentile) · tangP (spread of RSI 1H/4H/1D/1W-last-completed, expanding own percentile) ·
  pos60 · ok4 (all four RSIs present).
  comp(t) = ampP ≤ 5 & tangP ≤ 30.   C10(t) = comp on any bar t−10..t (same chain).   CF10(t) = C10 & pos60(t) < 0.2.
Kept fire bars need the compression state KNOWN (finite ampP and tangP) on every bar t−10..t — same filter for both arms (review).
Edge fires: lake atoms/indptr+rows → lake bars_1d (sym, d) → Book21 row via rows_of("sym"). Kept: Book21 ok rows with ok4 on the fire bar.
→ data/fires.parquet (atom, row, d, sym, C10, CF10, pos60), data/meta.json"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, numba, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
IH = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday"; MB = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m"
TEST = os.environ.get("CS_TEST"); CHUNK = 1500

bk = Book21(first="2004-01-02", last="2026-12-31")
LIQ = np.zeros(bk.n, bool); LIQ[pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row"]).row.to_numpy()] = True
tk = np.asarray(bk.tk).astype(str); sym = bk.B["sym"].to_numpy().astype(str); D = bk.D.astype(str)
keep_tk = np.unique(tk[bk.ok])
if TEST: keep_tk = np.unique(tk[np.isin(sym, TEST.split(","))])
log("chains", len(keep_tk))


@numba.njit(cache=True)
def wilder(c, h, l, starts, ends):
    N = len(c); rsi = np.full(N, np.nan); atr = np.full(N, np.nan)
    for s in range(len(starts)):
        a = starts[s]; e = ends[s]; up = np.nan; dn = np.nan; tr_ = np.nan
        for i in range(a + 1, e):
            ch = c[i] - c[i - 1]; u = max(ch, 0.0); d_ = max(-ch, 0.0)
            tr = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
            if np.isnan(up): up = u; dn = d_; tr_ = tr
            else: up += (u - up) / 14.0; dn += (d_ - dn) / 14.0; tr_ += (tr - tr_) / 14.0
            if i - a >= 14:
                rsi[i] = 100.0 if dn == 0 else 100.0 - 100.0 / (1.0 + up / dn); atr[i] = tr_
    return rsi, atr


@numba.njit(cache=True)
def onset(x, tid):
    out = np.zeros(len(x), np.bool_); last = -10**9; prev_t = -1
    for i in range(len(x)):
        if tid[i] != prev_t: last = -10**9; prev_t = tid[i]
        if x[i]:
            if i - last > 10: out[i] = True
            last = i
    return out


@numba.njit(cache=True)
def scan(st, h, l, c, tidv, N):
    K = len(st); kind = np.zeros(K, np.int8); ev = np.full(K, -1); top = np.full(K, np.nan); bot = np.full(K, np.nan)
    for k in range(K):
        t = st[k]
        if t - 19 < 0 or tidv[t - 19] != tidv[t]: continue
        ht = h[t - 19:t + 1].max(); lb = l[t - 19:t + 1].min(); top[k] = ht; bot[k] = lb
        for j in range(t + 1, min(t + 41, N)):
            if tidv[j] != tidv[t]: break
            if c[j] > ht: kind[k] = 1; ev[k] = j; break
            if c[j] < lb: kind[k] = 2; break
    return kind, ev, top, bot


def intraday(syms, tf):
    con = duckdb.connect(f"{IH}/hist_{tf}.duckdb", read_only=True); con.execute("SET memory_limit='3GB'; SET threads=4")
    con.register("S", pd.DataFrame({"s": syms}))
    a = con.execute("SELECT ticker AS sym, strftime(CAST(date AS DATE), '%Y-%m-%d') AS d, max_by(rsi_14, date) AS r "
                    "FROM bars WHERE ticker IN (SELECT s FROM S) AND minute(date) = 30 GROUP BY 1, 2").df(); con.close()
    parts = []
    for s in syms:
        p = f"{MB}/{tf}/{s}.parquet"
        if os.path.exists(p):
            x = pd.read_parquet(p, columns=["day", "b", "rsi14"]).sort_values(["day", "b"]).groupby("day").rsi14.last()
            parts.append(pd.DataFrame({"sym": s, "d": x.index.astype(str), "r": x.to_numpy()}))
    b_ = pd.concat(parts) if parts else a.iloc[:0]
    return pd.concat([a[a.d < "2022-01-01"], b_[b_.d >= "2022-01-01"]]).drop_duplicates(["sym", "d"]).set_index(["sym", "d"]).r


def chunk(ctk):
    rows = np.flatnonzero(np.isin(tk, ctk))
    F = pd.DataFrame({"row": rows, "tk": tk[rows], "sym": sym[rows], "d": D[rows], "h": bk.h[rows], "l": bk.l[rows], "c": bk.c[rows]})
    syms = sorted(F.sym.unique()); ix = pd.MultiIndex.from_arrays([F.sym, F.d])
    for tf, col in (("1h", "rsiH1"), ("4h", "rsiH4")): F[col] = intraday(syms, tf).reindex(ix).to_numpy()
    tid = pd.factorize(F.tk, sort=False)[0]; starts = np.r_[0, np.flatnonzero(np.diff(tid)) + 1]; ends = np.r_[starts[1:], len(F)]
    F["rsiD"], _ = wilder(F.c.to_numpy(float), F.h.to_numpy(float), F.l.to_numpy(float), starts, ends)
    g = F.groupby(tid, sort=False)
    F["amp"] = g.rsiD.transform(lambda s: s.rolling(20).max() - s.rolling(20).min())
    F["wk"] = pd.to_datetime(F.d).dt.to_period("W-FRI").astype(str)
    Wk = F.groupby([tid, F.wk], sort=False).agg(c=("c", "last"), first=("row", "first")).reset_index().rename(columns={"level_0": "tid"})
    Wk = Wk.sort_values("first").reset_index(drop=True)
    wt = Wk.tid.to_numpy(); ws = np.r_[0, np.flatnonzero(np.diff(wt)) + 1]; we = np.r_[ws[1:], len(Wk)]
    wr, _ = wilder(Wk.c.to_numpy(float), Wk.c.to_numpy(float), Wk.c.to_numpy(float), ws, we)
    Wk["rsiW_prev"] = pd.Series(wr).groupby(wt).shift(1).to_numpy()
    F["rsiW"] = pd.Series(Wk.set_index(["tid", "wk"]).rsiW_prev).reindex(pd.MultiIndex.from_arrays([tid, F.wk])).to_numpy()
    L4 = F[["rsiH1", "rsiH4", "rsiD", "rsiW"]].to_numpy(); ok4 = np.isfinite(L4).all(1)
    F["tang"] = np.where(ok4, L4.max(1) - L4.min(1), np.nan)
    g = F.groupby(tid, sort=False)
    F["ampP"] = g.amp.transform(lambda s: s.expanding(120).rank(pct=True) * 100)
    F["tangP"] = F.tang.groupby(tid).transform(lambda s: s.expanding(120).rank(pct=True) * 100)
    lo60 = g.l.transform(lambda s: s.rolling(60).min()); hi60 = g.h.transform(lambda s: s.rolling(60).max())
    pos = ((F.c - lo60) / (hi60 - lo60)).to_numpy()
    comp = (F.ampP.to_numpy() <= 5) & (F.tangP.to_numpy() <= 30)
    c10 = pd.Series(comp.astype(float)).groupby(tid).transform(lambda x: x.rolling(11, min_periods=1).max()).to_numpy() > 0
    known = (np.isfinite(F.ampP.to_numpy()) & np.isfinite(F.tangP.to_numpy())).astype(float)
    k10 = pd.Series(known).groupby(tid).transform(lambda x: x.rolling(11, min_periods=11).min()).to_numpy() == 1   # state known on all of t−10..t (review)
    E = pd.DataFrame({"row": F.row.to_numpy(), "C10": c10, "pos60": pos, "ok4": ok4 & k10})
    E = E[E.ok4 & bk.ok[E.row.to_numpy()]].drop(columns="ok4")
    cnt = {"comp_rows": int(comp.sum())}; cov = pd.DataFrame({"y": F.d.str[:4], "all4": ok4}).groupby("y").all4.agg(["sum", "size"])
    return E, cnt, cov


EV = []; CNT = {}; COV = None
parts = [keep_tk[i:i + CHUNK] for i in range(0, len(keep_tk), CHUNK)]
for k, ctk in enumerate(parts):
    E, cnt, cov = chunk(ctk); EV.append(E)
    for kk, v in cnt.items(): CNT[str(kk)] = CNT.get(str(kk), 0) + int(v)
    COV = cov if COV is None else COV.add(cov, fill_value=0)
    log(f"chunk {k + 1}/{len(parts)} rows {len(E)}")
S = pd.concat(EV, ignore_index=True).set_index("row")
log("state rows", len(S))
import json as _j
LK = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/"
A = _j.load(open(LK + "atoms/atoms.json")); ip = np.load(LK + "atoms/indptr.npy"); rr = np.load(LK + "atoms/rows.npy", mmap_mode="r")
LB = pd.read_parquet(LK + "bars_1d.parquet", columns=["sym", "d"])
names, lrs = [], []
for k, nm in enumerate(A["names"]):
    if nm.startswith("EDGE:"): names.append(nm); lrs.append(np.asarray(rr[ip[k]:ip[k + 1]]))
allr = np.concatenate(lrs); x = LB.iloc[allr]
BR = bk.rows_of("sym", x.sym.to_numpy(), x.d.to_numpy())               # one call (builds the index once)
cuts = np.cumsum([0] + [len(v) for v in lrs]); out = []; match = {}
inS = np.zeros(bk.n, bool); inS[S.index.to_numpy()] = True
for j, nm in enumerate(names):
    br = BR[cuts[j]:cuts[j + 1]]; match[nm] = round(float((br >= 0).mean()), 4)
    br = np.unique(br[br >= 0]); br = br[inS[br]]
    out.append(pd.DataFrame({"atom": nm, "row": br}))
Fz = pd.concat(out, ignore_index=True)
Fz = Fz.join(S, on="row"); Fz["CF10"] = Fz.C10 & (Fz.pos60 < 0.2)
Fz["d"] = D[Fz.row.to_numpy()]; Fz["sym"] = sym[Fz.row.to_numpy()]; Fz["tk"] = tk[Fz.row.to_numpy()]
Fz.to_parquet(f"{H}/data/fires{'_TEST' if TEST else ''}.parquet", index=False)
g = Fz.groupby("atom")
meta = {"state_rows": int(len(S)), "fires": int(len(Fz)), "atoms": int(Fz.atom.nunique()), "dup_atom_row": int(Fz.duplicated(["atom", "row"]).sum()),
        "share_C10": round(float(Fz.C10.mean()), 4), "share_CF10": round(float(Fz.CF10.mean()), 4),
        "lake_to_book21_match_min": min(match.values()), "lake_to_book21_match_median": float(np.median(list(match.values()))),
        "per_atom": {a_: [int(len(v)), int(v.C10.sum()), int(v.CF10.sum())] for a_, v in g},
        "all4_coverage_by_year": (COV["sum"] / COV["size"]).round(3).to_dict(), "d_min": Fz.d.min(), "d_max": Fz.d.max()}
_j.dump(meta, open(f"{H}/data/meta{'_TEST' if TEST else ''}.json", "w"), indent=1, default=str)
print({k_: v for k_, v in meta.items() if k_ not in ("per_atom", "all4_coverage_by_year")}); log("done")
