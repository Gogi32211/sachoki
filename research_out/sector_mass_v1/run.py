"""SECTOR_MASS_V1 — sector-level mass-bottom days (k=2). See spec.json."""
import os, sys, json, time, hashlib, warnings; warnings.filterwarnings("ignore")
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{R}/backend")
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import duckdb, edge_replay as ER
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; rng = np.random.default_rng(20261023); Q = 0.05 / 2 / 2 * 100
MINE, VERIFY = ("2021-10-01", "2023-12-31"), ("2024-01-01", "2026-07-20")
BOTTOM = ER.MASS_BOTTOM_COLS


@njit(cache=True)
def trail_ret(o, h, l, c, atrp, b, jend):
    e = o[b + 1] * (1 + S_)
    if not (e > 0): return np.nan
    tr = atrp[b] * 12.0
    if not (tr == tr): return np.nan
    tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend)
    for q in range(b + 1, end):
        if q > b + 1 and o[q] <= hd: return o[q] / e - 1 - S_
        if l[q] <= hd: return -0.15 - S_
        pk = max(pk, h[q]); ts = pk * (1 - tr)
        if q > b + 1 and o[q] <= ts: return o[q] / e - 1 - S_
        if l[q] <= ts: return ts / e - 1 - S_
    return c[end - 1] / e - 1 - S_


grp, as_of = ER._frame(64, 3_000_000); log("frame", len(grp), "as_of", as_of)
bot = set()
for tk, g in grp.items():
    bc = [x for x in BOTTOM if x in g]
    if bc:
        ds = g["date"].astype(str).str[:10].to_numpy()
        for d in ds[g[bc].fillna(False).astype(bool).any(axis=1).to_numpy()]: bot.add((tk, d))
ER._CACHE.clear(); del grp
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av FROM bars
    WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); D = B.d.to_numpy()
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]; ends_of = np.repeat(ends, ends - starts)
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
ok = (c >= 8) & (c * B.av.to_numpy(float) >= 3e6) & np.isfinite(atrp) & (D >= MINE[0]) & (D <= VERIFY[1]) & (np.arange(n) + 61 < ends_of)
smap = json.load(open(f"{R}/data/sector_map.json")); sec = np.array([smap.get(t, "") or "" for t in tk], dtype=object)
band = np.where(c >= 89, 2, np.where(c >= 21, 1, 0))
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda ix: np.searchsorted(qs, atrp[ix])
Cc = pd.DataFrame({"d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100}).dropna()
cm = Cc.groupby(["d", "b", "q"]).r.mean()
ix = np.flatnonzero(ok)
X = pd.DataFrame({"d": D[ix], "sec": sec[ix], "f": [(t, d) in bot for t, d in zip(tk[ix], D[ix])]})
X["ret"] = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ix]) * 100
X["adj"] = X.ret - cm.reindex(pd.MultiIndex.from_arrays([D[ix], band[ix], aq(ix)])).to_numpy()
log("liquid bars with outcome", len(X), "· bottom fires", int(X.f.sum()))
mkt = X.groupby("d").f.mean()                                  # market bottom breadth
X = X[X.sec != ""]
G = X.groupby(["sec", "d"]).agg(n=("f", "size"), nf=("f", "sum"), adj=("adj", "mean")).reset_index()
G = G[G.n >= 15]; G["share"] = G.nf / G.n; G["mkt"] = G.d.map(mkt)
FA = X[X.f].groupby(["sec", "d"]).adj.mean(); NA = X[~X.f].groupby(["sec", "d"]).adj.mean()
G["fire_adj"] = [FA.get((s_, d_), np.nan) for s_, d_ in zip(G.sec, G.d)]
G["rest_adj"] = [NA.get((s_, d_), np.nan) for s_, d_ in zip(G.sec, G.d)]
days = sorted(set(D[ix])); pos = {d: i for i, d in enumerate(days)}


def episodes(q):
    out = []
    for s_, g in G.groupby("sec"):
        thr = g[(g.d >= MINE[0]) & (g.d <= MINE[1])].share.quantile(q)
        md = g[g.share > thr].sort_values("d")
        cur = []
        for r in md.itertuples():
            if cur and pos[r.d] - pos[cur[-1].d] <= 5: cur.append(r)
            else:
                if cur: out.append(cur)
                cur = [r]
        if cur: out.append(cur)
    E = pd.DataFrame([dict(sec=e[0].sec, d=e[0].d, days=len(e), share=e[0].share, mkt=e[0].mkt, n=e[0].n, adj=e[0].adj,
                           fire_adj=e[0].fire_adj, rest_adj=e[0].rest_adj) for e in out]).sort_values("d").reset_index(drop=True)
    mass_keys = {(r.sec, r.d) for e in out for r in e}
    return E, mass_keys


def boot(v):
    v = np.asarray(v, float); v = v[np.isfinite(v)]
    if len(v) < 3: return (float(np.mean(v)) if len(v) else np.nan, np.nan, np.nan)
    I = rng.integers(0, len(v), (2000, len(v))); return float(v.mean()), *np.percentile(v[I].mean(1), [Q, 100 - Q])


def evaluate(q, verbose=False):
    E, mk = episodes(q)
    base = G[[(s_, d_) not in mk for s_, d_ in zip(G.sec, G.d)]]
    base_adj = base.groupby("sec").adj.mean()
    E["A"] = E.adj - E.sec.map(base_adj); E["B"] = E.fire_adj - E.rest_adj
    P = E[E.mkt < 0.15]
    res = {}
    for name, frame in (("specific", P), ("all", E)):
        r_ = {}
        for t_ in ("A", "B"):
            m_ = boot(frame[t_]); mi = frame[frame.d <= MINE[1]][t_].mean(); ve = frame[frame.d >= VERIFY[0]][t_].mean()
            r_[t_] = dict(est=[round(x, 2) for x in m_], mine=round(float(mi), 2), verify=round(float(ve), 2),
                          n_mine=int((frame.d <= MINE[1]).sum()), n_verify=int((frame.d >= VERIFY[0]).sum()),
                          verdict="PASS" if (np.isfinite(m_[1]) and (m_[1] > 0 or m_[2] < 0) and np.sign(mi) == np.sign(ve) == np.sign(m_[0])) else "NULL")
        res[name] = dict(n=len(frame), **r_)
    if verbose:
        print(f"\nq={q}: {len(E)} episodes, {len(P)} sector-specific (market breadth < 15 %)")
        print(P.groupby("sec").size().to_dict())
        print(f"{'date':10s} {'sector':24s} {'days':>4s} {'share':>6s} {'mkt':>5s} {'n':>4s} {'A':>6s} {'B':>6s}")
        for r in P.itertuples():
            print(f"{r.d:10s} {r.sec[:24]:24s} {r.days:4d} {r.share:6.1%} {r.mkt:5.1%} {r.n:4d} {r.A:+6.2f} {r.B:+6.2f}")
    return res


main = evaluate(0.98, verbose=True)
for k_ in ("specific", "all"):
    for t_ in ("A", "B"):
        x = main[k_][t_]; print(f"{k_:8s} {t_}: {x['est']} · MINE {x['mine']} (n {x['n_mine']}) / VERIFY {x['verify']} (n {x['n_verify']}) → {x['verdict'] if k_ == 'specific' else 'descriptive'}")
print("\nstability:")
for q in (0.95, 0.99):
    r_ = evaluate(q); print(f"  q{q}: specific n {r_['specific']['n']} · A {r_['specific']['A']['est']} · B {r_['specific']['B']['est']} | all n {r_['all']['n']} · A {r_['all']['A']['est']}")
json.dump(dict(seal=SEAL, main=main), open(f"{H}/RESULT.json", "w"), indent=1, default=str)
