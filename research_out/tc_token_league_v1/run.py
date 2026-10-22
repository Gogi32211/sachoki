"""TC_TOKEN_LEAGUE_V1 — sealed (k=2). VERIFY read once. usage: python run.py <seal16>"""
import os, sys, re, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; MINE = ("2021-10-01", "2023-12-31"); VER = ("2024-01-01", "2026-07-20")
K = 2; Q = 0.05 / K / 2 * 100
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
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr FROM bars
    WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts); D = B.d.to_numpy()
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
ok = (D >= MINE[0]) & (D <= VER[1]) & (c >= 8) & np.isfinite(atrp) & (np.arange(n) + 2 < ends_of)
log("bars", n, "eligible", int(ok.sum()))
band = np.where(c >= 21, np.where(c <= 89, "21-89", "89+"), "8-21")
win = np.where(D <= MINE[1], "MINE", "VERIFY")
qs = None


def score(idx):
    return np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in idx]) * 100


ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
cr = score(ctrl); m = np.isfinite(cr); ctrl, cr = ctrl[m], cr[m]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8])
aq = lambda idx: np.searchsorted(qs, atrp[idx])
C = pd.DataFrame({"w": win[ctrl], "d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": cr})
cmean = C.groupby(["w", "d", "b", "q"]).r.mean()
log("control", len(C))

# events
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D]))
T = pd.read_parquet(f"{R}/data/tc_signals.parquet")
T["bi"] = pos.reindex(pd.MultiIndex.from_arrays([T.ticker.to_numpy(), T.date.to_numpy()])).to_numpy()
T = T[T.bi.notna()]; T["bi"] = T.bi.astype(np.int64); T = T[ok[T.bi.to_numpy()]]
ev = []
for col, tf, side in (("tc_bull", "D", "↑"), ("tc_bear", "D", "↓"), ("tc_bull_w", "W", "↑"), ("tc_bear_w", "W", "↓")):
    s = T[["bi", col]].copy(); s = s[s[col].fillna("") != ""]
    s = s.assign(tok=s[col].str.split()).explode("tok")
    s["tok"] = s.tok.str.replace(r"q\d+$", "", regex=True); s["tf"] = tf
    ev.append(s[["bi", "tok", "tf"]])
EV = pd.concat(ev, ignore_index=True).drop_duplicates()
ub = np.unique(EV.bi.to_numpy()); rr = pd.Series(score(ub), index=ub)
EV["ret"] = rr.reindex(EV.bi.to_numpy()).to_numpy()
bi = EV.bi.to_numpy()
EV["d"] = D[bi]; EV["band"] = band[bi]; EV["w"] = win[bi]; EV["yr"] = EV.d.str[:4]
EV["adj"] = EV.ret - cmean.reindex(pd.MultiIndex.from_arrays([EV.w, EV.d, EV.band, aq(bi)])).to_numpy()
EV = EV[EV.adj.notna()].reset_index(drop=True)
log("events scored", len(EV), "tokens", EV.groupby(["tf", "tok"]).ngroups)


def tstat(x, d):
    days, ix = np.unique(d, return_inverse=True); sx = np.bincount(ix, weights=x); nx = np.bincount(ix)
    m_ = x.mean(); res = sx - nx * m_
    se = np.sqrt((res ** 2).sum()) / len(x)
    return m_ / se if se > 0 else 0.0


def boot_ci(x, d, nb=2000, wts=None):
    wts = np.ones_like(x) if wts is None else wts
    days, ix = np.unique(d, return_inverse=True)
    sx = np.bincount(ix, weights=x * wts); sw = np.bincount(ix, weights=wts)
    I = rng.integers(0, len(days), (nb, len(days)))
    return np.percentile(sx[I].sum(1) / sw[I].sum(1), [Q, 100 - Q])


def boot_diff(A, Bg, nb=2000):
    """token-equal weighted mean(G5) - mean(G1), resampling days jointly."""
    allD = np.unique(np.r_[A.d.to_numpy(), Bg.d.to_numpy()]); di = {d: i for i, d in enumerate(allD)}
    def agg(G):
        w = 1.0 / G.groupby("tok").tok.transform("size").to_numpy()
        ix = np.array([di[d] for d in G.d.to_numpy()])
        return np.bincount(ix, weights=G.adj.to_numpy() * w, minlength=len(allD)), np.bincount(ix, weights=w, minlength=len(allD))
    sa, wa = agg(A); sb, wb = agg(Bg)
    I = rng.integers(0, len(allD), (nb, len(allD)))
    bs = sa[I].sum(1) / wa[I].sum(1) - sb[I].sum(1) / wb[I].sum(1)
    pt = sa.sum() / wa.sum() - sb.sum() / wb.sum()
    return pt, *np.percentile(bs, [Q, 100 - Q])


def teq(G):
    w = 1.0 / G.groupby("tok").tok.transform("size").to_numpy()
    return float((G.adj.to_numpy() * w).sum() / w.sum())


rows = []
for (tf, tok, bd, w_), G in EV.groupby(["tf", "tok", "band", "w"]):
    if bd == "89+": continue
    x = G.adj.to_numpy(); dd = G.d.to_numpy()
    rows.append(dict(tf=tf, tok=tok, band=bd, win=w_, n=len(x), raw=G.ret.mean(), adj=x.mean(), t=tstat(x, dd)))
TT = pd.DataFrame(rows).pivot_table(index=["tf", "tok", "band"], columns="win", values=["n", "raw", "adj", "t"]).reset_index()
TT.columns = ["_".join([c for c in col if c]).strip("_") for col in TT.columns]
TT.to_csv(f"{H}/token_table.csv", index=False)

pd.set_option("display.width", 220); pd.set_option("display.max_rows", 200)
verdict = {}
for bd in ("21-89", "8-21"):
    for tf in ("D", "W"):
        X = TT[(TT.tf == tf) & (TT.band == bd) & (TT.n_MINE >= 300) & (TT.n_VERIFY >= 300)].sort_values("t_MINE").reset_index(drop=True)
        if len(X) < 10:
            print(f"\n-- {bd} {tf}: only {len(X)} eligible tokens — THIN"); continue
        X["G"] = pd.qcut(np.arange(len(X)), 5, labels=[1, 2, 3, 4, 5]).astype(int)
        print(f"\n════ ${bd} · {'DAILY' if tf == 'D' else 'WEEKLY'} · {len(X)} eligible tokens (MINE-ranked by t, G1 weakest → G5 strongest) ════")
        print(X[["G", "tok", "n_MINE", "adj_MINE", "t_MINE", "n_VERIFY", "adj_VERIFY", "t_VERIFY"]].round(2).to_string(index=False))
        EVb = EV[(EV.tf == tf) & (EV.band == bd) & (EV.w == "VERIFY")]
        gm = []
        for g in range(1, 6):
            gm.append(teq(EVb[EVb.tok.isin(X[X.G == g].tok)]))
        G5 = EVb[EVb.tok.isin(X[X.G == 5].tok)]; G1 = EVb[EVb.tok.isin(X[X.G == 1].tok)]
        pt, lo, hi = boot_diff(G5, G1)
        yrs = {y: teq(G5[G5.yr == y]) - teq(G1[G1.yr == y]) for y in ("2024", "2025", "2026")}
        rho = pd.Series(X.t_MINE).rank().corr(pd.Series(X.adj_VERIFY).rank())
        perm = np.array([pd.Series(X.t_MINE.to_numpy()).rank().corr(pd.Series(rng.permutation(X.adj_VERIFY.to_numpy())).rank()) for _ in range(4000)])
        p = float((perm >= rho).mean())
        print(f"VERIFY group means G1..G5 (token-equal): {' '.join(f'{v:+.2f}' for v in gm)}")
        print(f"G5−G1 {pt:+.2f} [{lo:+.2f},{hi:+.2f}] yrs {' '.join(f'{y[2:]}:{v:+.2f}' for y, v in yrs.items())} · Spearman ρ(MINE t, VERIFY adj) {rho:+.3f} p {p:.3f}")
        if bd == "21-89":
            ok_ = (lo > 0) and sum(v > 0 for v in yrs.values()) >= 2 and rho > 0 and p < 0.025
            verdict[f"ladder_{tf}"] = "PASS" if ok_ else "NULL"

print("\n════ named candidates, DAILY, VERIFY (descriptive) ════")
for bd in ("21-89", "8-21"):
    for tok in ("EXH↑", "ISL↑", "KRB↑", "2BR↑"):
        G = EV[(EV.tf == "D") & (EV.tok == tok) & (EV.band == bd)]
        line = f"{tok:5s} ${bd:6s}"
        for w_ in ("MINE", "VERIFY"):
            g = G[G.w == w_]
            if len(g) < 50: line += f" | {w_} n {len(g)} thin"; continue
            lo, hi = boot_ci(g.adj.to_numpy(), g.d.to_numpy())
            line += f" | {w_} n {len(g):5d} raw {g.ret.mean():+.2f} adj {g.adj.mean():+.2f} [{lo:+.2f},{hi:+.2f}]"
        print(line)
print("\n════ VERDICT ($21-89, k=2) ════", verdict)
log("done")
