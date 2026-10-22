"""RS_TURN_ADJ_V1 — sealed (k=2). VERIFY read once. usage: python run.py <seal16>"""
import os, sys, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; MINE = ("2021-10-01", "2023-12-31"); VER = ("2024-01-01", "2026-07-20")
K = 2; Q = 0.05 / K / 2 * 100; NSHUF = 500
rng = np.random.default_rng(20261022)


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
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av FROM bars
    WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts); D = B.d.to_numpy()
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
liq = (c * B.av.to_numpy(float) >= 3e6) & (c >= 8)
ok = (D >= MINE[0]) & (D <= VER[1]) & liq & np.isfinite(atrp) & (np.arange(n) + 2 < ends_of)
band = np.where(c >= 21, np.where(c <= 89, "21-89", "89+"), "8-21"); win = np.where(D <= MINE[1], "MINE", "VERIFY")
log("bars", n, "eligible", int(ok.sum()))

A = pd.read_parquet(f"{R}/data/anatomy_signals.parquet", columns=["ticker", "date", "v", "rs"])
A["date"] = A.date.astype(str).str[:10]
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D]))
A["bi"] = pos.reindex(pd.MultiIndex.from_arrays([A.ticker.to_numpy(), A.date.to_numpy()])).to_numpy()
A = A[A.bi.notna()]; ai = A.bi.astype(np.int64).to_numpy()
v = np.full(n, "", dtype=object); v[ai] = A.v.fillna("").to_numpy(); rs = np.zeros(n, bool); rs[ai] = A.rs.fillna(False).to_numpy(bool)
same1 = np.r_[False, tk[1:] == tk[:-1]]
cont = v == "cont"
prev_v = np.r_[np.array([""], dtype=object), v[:-1]]; prev_rs = np.r_[False, rs[:-1]]
adj_rs = cont & same1 & (prev_v == "rev") & prev_rs
adj_any = cont & same1 & (prev_v == "rev")
bot = (v == "rev") | (v == "shake")
recent = np.zeros(n, bool)
for k in range(1, 11):
    sh = np.zeros(n, bool); sh[k:] = bot[:-k]; okk = np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]; recent |= sh & okk
nob = cont & ~recent
log("census (eligible): ADJ_RS", int((adj_rs & ok).sum()), "ADJ_any", int((adj_any & ok).sum()), "NO_BOTTOM", int((nob & ok).sum()))


def score(idx):
    return np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in idx]) * 100


ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
cr = score(ctrl); m = np.isfinite(cr); ctrl, cr = ctrl[m], cr[m]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda idx: np.searchsorted(qs, atrp[idx])
cmean = pd.DataFrame({"w": win[ctrl], "d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": cr}).groupby(["w", "d", "b", "q"]).r.mean()
log("control", len(ctrl))


def frame(idx, cell):
    r = score(idx)
    F = pd.DataFrame({"i": idx, "cell": cell, "d": D[idx], "band": band[idx], "w": win[idx], "ret": r})
    F["adj"] = F.ret - cmean.reindex(pd.MultiIndex.from_arrays([F.w, F.d, F.band, aq(idx)])).to_numpy()
    F["yr"] = F.d.str[:4]
    return F[F.adj.notna()]


F = pd.concat([frame(np.flatnonzero(adj_rs & ok), "ADJ_RS"), frame(np.flatnonzero(nob & ok), "NO_BOTTOM"),
               frame(np.flatnonzero(adj_any & ok & ~adj_rs), "ADJ_noRS")], ignore_index=True)
log("scored", len(F))


def boot_diff(G, ca, cb, nb=2000):
    days, ix = np.unique(G.d.to_numpy(), return_inverse=True); x = G.adj.to_numpy()
    ma = (G.cell == ca).to_numpy(); mb = (G.cell == cb).to_numpy()
    sa = np.bincount(ix, x * ma, len(days)); na = np.bincount(ix, ma.astype(float), len(days))
    sb = np.bincount(ix, x * mb, len(days)); nbb = np.bincount(ix, mb.astype(float), len(days))
    I = rng.integers(0, len(days), (nb, len(days)))
    return np.percentile(sa[I].sum(1) / na[I].sum(1) - sb[I].sum(1) / nbb[I].sum(1), [Q, 100 - Q])


def placebo(G, ca, cb, real):
    G = G[G.cell.isin([ca, cb])]; lab = G.cell.to_numpy(); x = G.adj.to_numpy(); na = (lab == ca).sum()
    out = []
    for _ in range(NSHUF):
        p = rng.permutation(len(x)); out.append(x[p[:na]].mean() - x[p[na:]].mean())
    out = np.array(out); return float((np.abs(out) >= abs(real)).mean()), float(out.std())


print("\n===== TEST A · Δ = mean(adj | 🔻💪→🔺) − mean(adj | 🔺 with no bottom in 10 bars), long book exit, pp =====")
resA = {}
for bd in ("21-89", "8-21", "89+"):
    for cell in ("ADJ_RS", "ADJ_noRS"):
        line = f"{cell:9s} ${bd:6s}"
        for w_ in ("MINE", "VERIFY"):
            G = F[(F.band == bd) & (F.w == w_) & F.cell.isin([cell, "NO_BOTTOM"])]
            na_, nb_ = int((G.cell == cell).sum()), int((G.cell == "NO_BOTTOM").sum())
            if na_ < 100: line += f" | {w_} thin ({na_})"; continue
            dl = G.adj[G.cell == cell].mean() - G.adj[G.cell == "NO_BOTTOM"].mean()
            lo, hi = boot_diff(G, cell, "NO_BOTTOM"); p, sd = placebo(G, cell, "NO_BOTTOM", dl)
            yrs = {y: G[(G.yr == y) & (G.cell == cell)].adj.mean() - G[(G.yr == y) & (G.cell == "NO_BOTTOM")].adj.mean()
                   for y in sorted(G.yr.unique()) if ((G.yr == y) & (G.cell == cell)).sum() >= 30}
            line += (f" | {w_} N {na_:5d} vs {nb_:6d} raw {G.ret[G.cell == cell].mean():+.2f}/{G.ret[G.cell == 'NO_BOTTOM'].mean():+.2f}"
                     f" Δ {dl:+.2f} [{lo:+.2f},{hi:+.2f}] placebo p {p:.3f} sd {sd:.2f} {' '.join(f'{y[2:]}:{v_:+.2f}' for y, v_ in yrs.items())}")
            if bd == "21-89" and cell == "ADJ_RS":
                resA[w_] = dict(d=dl, lo=lo, hi=hi, p=p, yrs=yrs)
        print(line)

print("\n===== TEST B · paired: entry after the 🔺 bar (t) − entry after the 🔻💪 bar (t−1), same episode =====")
resB = {}
for bd in ("21-89", "8-21", "89+"):
    E = F[(F.cell == "ADJ_RS") & (F.band == bd)]
    rp = score(E.i.to_numpy() - 1)
    E = E.assign(prev=rp, diff=E.ret.to_numpy() - rp); E = E[np.isfinite(E["diff"])]
    line = f"${bd:6s}"
    for w_ in ("MINE", "VERIFY"):
        G = E[E.w == w_]
        if len(G) < 100: line += f" | {w_} thin ({len(G)})"; continue
        days, ix = np.unique(G.d.to_numpy(), return_inverse=True); x = G["diff"].to_numpy()
        sx = np.bincount(ix, x); nx = np.bincount(ix); I = rng.integers(0, len(days), (2000, len(days)))
        lo, hi = np.percentile(sx[I].sum(1) / nx[I].sum(1), [Q, 100 - Q])
        yrs = {y: G[G.yr == y]["diff"].mean() for y in sorted(G.yr.unique()) if (G.yr == y).sum() >= 30}
        line += (f" | {w_} N {len(G):5d} at🔻💪 {G.prev.mean():+.2f} at🔺 {G.ret.mean():+.2f} Δ {x.mean():+.2f} [{lo:+.2f},{hi:+.2f}] "
                 f"{' '.join(f'{y[2:]}:{v_:+.2f}' for y, v_ in yrs.items())}")
        if bd == "21-89":
            resB[w_] = dict(d=x.mean(), lo=lo, hi=hi, yrs=yrs)
    print(line)

print("\n===== VERDICT ($21-89, k=2) =====")
if "MINE" in resA and "VERIFY" in resA:
    m_, v_ = resA["MINE"], resA["VERIFY"]
    yv = sum(v_["yrs"].get(y, -1) > 0 for y in ("2024", "2025", "2026"))
    okA = m_["d"] > 0 and v_["d"] > 0 and m_["p"] < 0.05 and v_["p"] < 0.05 and v_["lo"] > 0 and yv >= 2
    print(f"A  MINE Δ {m_['d']:+.2f} p {m_['p']:.3f} · VERIFY Δ {v_['d']:+.2f} [{v_['lo']:+.2f},{v_['hi']:+.2f}] p {v_['p']:.3f} · VERIFY yrs>0 {yv}/3 → {'PASS' if okA else 'NULL'}")
if "MINE" in resB and "VERIFY" in resB:
    m_, v_ = resB["MINE"], resB["VERIFY"]; sg = np.sign(v_["d"])
    yv = sum(np.sign(v_["yrs"].get(y, 0)) == sg for y in ("2024", "2025", "2026"))
    okB = (v_["lo"] > 0 or v_["hi"] < 0) and np.sign(m_["d"]) == sg and yv >= 2
    print(f"B  MINE Δ {m_['d']:+.2f} · VERIFY Δ {v_['d']:+.2f} [{v_['lo']:+.2f},{v_['hi']:+.2f}] · VERIFY yrs same sign {yv}/3 → "
          f"{('PASS — ' + ('waiting for 🔺 is better' if sg > 0 else 'entering at 🔻💪 is better')) if okB else 'NULL'}")
log("done")
