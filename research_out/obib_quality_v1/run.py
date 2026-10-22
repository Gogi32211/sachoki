"""OBIB_QUALITY_V1 — sealed (k=2). VERIFY read once. usage: python run.py <seal16>"""
import os, sys, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; MINE = ("2021-10-01", "2023-12-31"); VER = ("2024-01-01", "2026-07-20")
K = 2; Q = 0.05 / K / 2 * 100; rng = np.random.default_rng(20261023)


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


a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr FROM bars
    WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts); D = B.d.to_numpy()
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
ok = (D >= MINE[0]) & (D <= VER[1]) & (c >= 8) & np.isfinite(atrp) & (np.arange(n) + 2 < ends_of)
band = np.where(c >= 21, np.where(c <= 89, "21-89", "89+"), "8-21"); win = np.where(D <= MINE[1], "MINE", "VERIFY")
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D]))
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda ix: np.searchsorted(qs, atrp[ix])
C = pd.DataFrame({"w": win[ctrl], "d": D[ctrl], "b": band[ctrl], "q": aq(ctrl),
                  "r": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100}).dropna()
cm = C.groupby(["w", "d", "b", "q"]).r.mean()
T = pd.read_parquet(f"{R}/data/tc_signals.parquet", columns=["ticker", "date", "tc_bull", "tc_bear"])
T["bi"] = pos.reindex(pd.MultiIndex.from_arrays([T.ticker.to_numpy(), T.date.to_numpy()])).to_numpy()
T = T[T.bi.notna()]; T["bi"] = T.bi.astype(np.int64); T = T[ok[T.bi.to_numpy()]]
rows = []
for col in ("tc_bull", "tc_bear"):
    s = T[["bi", col]].copy(); s = s[s[col].fillna("") != ""]
    s = s.assign(tok=s[col].str.split()).explode("tok")
    m = s.tok.str.extract(r"^(OB|IB)([↑↓])q(\d)$"); s = s[m[0].notna()]; m = m[m[0].notna()]
    rows.append(pd.DataFrame({"bi": s.bi.to_numpy(), "k": (m[0] + m[1]).to_numpy(), "q": m[2].astype(int).to_numpy()}))
E = pd.concat(rows, ignore_index=True)
bi = E.bi.to_numpy()
E["ret"] = [trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) * 100 for i in bi]
E["d"] = D[bi]; E["w"] = win[bi]; E["band"] = band[bi]; E["yr"] = E.d.str[:4]
E["adj"] = E.ret - cm.reindex(pd.MultiIndex.from_arrays([E.w, E.d, E.band, aq(bi)])).to_numpy()
E = E[E.adj.notna()].reset_index(drop=True)
log("events", len(E), E.groupby("k").size().to_dict())


def diff(G, ma, mb, nb=2000):
    days, ix = np.unique(G.d.to_numpy(), return_inverse=True); x = G.adj.to_numpy()
    sa = np.bincount(ix, x * ma, len(days)); na = np.bincount(ix, ma.astype(float), len(days))
    sb = np.bincount(ix, x * mb, len(days)); nbb = np.bincount(ix, mb.astype(float), len(days))
    I = rng.integers(0, len(days), (nb, len(days)))
    return x[ma].mean() - x[mb].mean(), *np.percentile(sa[I].sum(1) / na[I].sum(1) - sb[I].sum(1) / nbb[I].sum(1), [Q, 100 - Q])


res = {}
TOP = {"OB↑": 4, "IB↑": 3, "OB↓": 4, "IB↓": 3}
for k_ in ("OB↑", "IB↑", "OB↓", "IB↓"):
    for bd in ("21-89", "8-21", "89+"):
        line = f"{k_} ${bd:6s}"
        for w_ in ("MINE", "VERIFY"):
            G = E[(E.k == k_) & (E.band == bd) & (E.w == w_)]
            lad = G.groupby("q").adj.agg(["mean", "size"])
            rho = pd.Series(lad.index).corr(pd.Series(lad["mean"].to_numpy()), method="spearman") if len(lad) > 2 else np.nan
            top = (G.q >= TOP[k_]).to_numpy(); bot = (G.q <= 1).to_numpy()
            rungs = " ".join(f"q{q}:{r['mean']:+.2f}(n{int(r['size'])})" for q, r in lad.iterrows())
            if top.sum() < 300 or bot.sum() < 300:
                line += f"\n   {w_:6s} {rungs} | THIN top {top.sum()} bottom {bot.sum()}"; continue
            d_, lo, hi = diff(G, top, bot)
            yrs = {y: G.adj[(G.yr == y).to_numpy() & top].mean() - G.adj[(G.yr == y).to_numpy() & bot].mean()
                   for y in sorted(G.yr.unique()) if ((G.yr == y).to_numpy() & top).sum() >= 30}
            line += f"\n   {w_:6s} {rungs} | top−bottom {d_:+.2f} [{lo:+.2f},{hi:+.2f}] ρ {rho:+.2f} yrs {' '.join(f'{y[2:]}:{v:+.2f}' for y, v in yrs.items())}"
            if bd == "21-89" and k_ in ("OB↑", "IB↑"): res[(k_, w_)] = dict(d=d_, lo=lo, hi=hi, rho=rho, yrs=yrs)
        print(line)
print("\n===== VERDICT ($21-89, k=2) =====")
for k_ in ("OB↑", "IB↑"):
    if (k_, "MINE") not in res or (k_, "VERIFY") not in res: print(k_, "THIN — no verdict"); continue
    m_, v_ = res[(k_, "MINE")], res[(k_, "VERIFY")]
    yv = sum(v_["yrs"].get(y, -1) > 0 for y in ("2024", "2025", "2026"))
    ok_ = v_["d"] > 0 and v_["lo"] > 0 and m_["d"] > 0 and yv >= 2 and v_["rho"] > 0
    print(f"{k_}: MINE {m_['d']:+.2f} · VERIFY {v_['d']:+.2f} [{v_['lo']:+.2f},{v_['hi']:+.2f}] ρ {v_['rho']:+.2f} · yrs>0 {yv}/3 → {'PASS' if ok_ else 'NULL'}")
log("done")
