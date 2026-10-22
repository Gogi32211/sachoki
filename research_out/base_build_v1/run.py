"""BASE_BUILD_V1 — sealed (k=2). VERIFY read once. usage: python run.py <seal16>"""
import os, sys, hashlib, time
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


@njit(cache=True)
def move_label(h, l, c, atr, t, jend):
    up = c[t] + 4 * atr[t]; dn = c[t] - 2 * atr[t]; end = min(t + 21, jend)
    for q in range(t + 1, end):
        if l[q] <= dn: return 0.0
        if h[q] >= up: return 1.0
    return 0.0


a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av,
    coalesce(phys_e,'') pe, coalesce(vol_bucket,'') vb FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts); D = B.d.to_numpy()
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
liq = (c * B.av.to_numpy(float) >= 3e6) & (c >= 21)
ok = (D >= MINE[0]) & (D <= VER[1]) & liq & np.isfinite(atrp) & (np.arange(n) + 2 < ends_of)
band = np.where(c <= 89, "21-89", "89+"); win = np.where(D <= MINE[1], "MINE", "VERIFY")
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D]))


def join(path, cols, datecol="date"):
    X = pd.read_parquet(path, columns=["ticker", datecol] + cols)
    X[datecol] = X[datecol].astype(str).str[:10]
    X["bi"] = pos.reindex(pd.MultiIndex.from_arrays([X.ticker.to_numpy(), X[datecol].to_numpy()])).to_numpy()
    return X[X.bi.notna()].assign(bi=lambda x: x.bi.astype(np.int64))


A_ = join(f"{R}/data/anatomy_signals.parquet", ["v", "rs"])
v = np.full(n, "", dtype=object); v[A_.bi] = A_.v.fillna("").to_numpy()
rs = np.zeros(n, bool); rs[A_.bi] = A_.rs.fillna(False).to_numpy(bool)
Ev = join(f"{R}/data/evidence.parquet", ["ev_n"]); evn = np.zeros(n); evn[Ev.bi] = Ev.ev_n.fillna(0).to_numpy(float)
Lv = join(f"{R}/data/lvx_signals.parquet", ["tier"]); lvx3 = np.zeros(n, bool); lvx3[Lv.bi] = Lv.tier.fillna(0).to_numpy(float) >= 3
Cf = join(f"{R}/data/edge_votes_v1.parquet", ["conf_n"], "session"); confn = np.full(n, np.nan); confn[Cf.bi] = Cf.conf_n.to_numpy(float)
log("joined stores")

pe = B.pe.to_numpy(); vb = B.vb.to_numpy()
e2 = (pe == "E2") | (pe == "E2★")
floor_rs = ((v == "rev") | (v == "shake")) & rs
ev4 = evn >= 4
absb = lvx3 | (np.isin(vb, ["B", "VB"]) & (c < o))


def roll_sum(x, w):
    x = x.astype(np.int32); cs = np.cumsum(np.r_[0, x]); out = np.full(n, -1, np.int32)
    for s, e in zip(starts, ends):
        if e - s >= w:
            idx = np.arange(s + w - 1, e); out[idx] = cs[idx + 1] - cs[idx + 1 - w]
    return out


def roll_ext(x, w, fn):
    s_ = pd.Series(x); g = pd.Series(tk)
    return s_.groupby(g, sort=False).transform(lambda y: getattr(y.rolling(w, min_periods=w), fn)()).to_numpy()


A1 = roll_sum(e2, 10) >= 7
A2 = roll_sum(floor_rs, 10) >= 2
A3 = confn >= 2
A4 = roll_sum(ev4, 10) >= 6
A5 = roll_sum(absb, 10) >= 1
hh = roll_ext(h, 20, "max"); ll = roll_ext(l, 20, "min")
A6 = (hh - ll) / ll <= 0.20
A7 = rs.copy()
AX = {"A1_spring": A1, "A2_floor_rs": A2, "A3_edge_fam": A3, "A4_evidence": A4, "A5_absorb": A5, "A6_base": A6, "A7_rs_now": A7}
valid = ok & (roll_sum(np.ones(n, bool), 20) >= 20) & np.isfinite(confn)
score = sum(m_.astype(np.int8) for m_ in AX.values())
score6 = score - A3.astype(np.int8)
log("axes built; eligible", int(valid.sum()))

# ── control ──
blk_s, blk_e = starts, ends
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(blk_s, blk_e)]); ctrl = ctrl[valid[ctrl]]
cret = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100
clab = np.array([move_label(h, l, c, atr, int(i), int(ends_of[i])) for i in ctrl]) * 100
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda idx: np.searchsorted(qs, atrp[idx])
C = pd.DataFrame({"w": win[ctrl], "d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": cret, "m": clab})
C = C[np.isfinite(C.r)]
cm_r = C.groupby(["w", "d", "b", "q"]).r.mean(); cm_m = C.groupby(["w", "d", "b", "q"]).m.mean()
log("control", len(C))

idx = np.flatnonzero(valid)
ret = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in idx]) * 100
mv = np.array([move_label(h, l, c, atr, int(i), int(ends_of[i])) for i in idx]) * 100
F = pd.DataFrame({"i": idx, "d": D[idx], "band": band[idx], "w": win[idx], "ret": ret, "mv": mv, "score": score[idx], "score6": score6[idx]})
for k_, m_ in AX.items(): F[k_] = m_[idx]
key = pd.MultiIndex.from_arrays([F.w, F.d, F.band, aq(idx)])
F["adj"] = F.ret - cm_r.reindex(key).to_numpy(); F["madj"] = F.mv - cm_m.reindex(key).to_numpy()
F = F[F.adj.notna() & F.madj.notna()].reset_index(drop=True); F["yr"] = F.d.str[:4]
log("scored", len(F))

pd.set_option("display.width", 220)
print("\n===== axis base rates and single-axis lift (all windows, descriptive) =====")
for k_ in AX:
    m_ = F[k_].to_numpy()
    print(f"{k_:13s} share {m_.mean()*100:5.1f}%  | with: adj {F.adj[m_].mean():+.2f} move {F.mv[m_].mean():.1f}%  · without: adj {F.adj[~m_].mean():+.2f} move {F.mv[~m_].mean():.1f}%")


def rung(s, top):
    return np.where(s >= top, top, np.where(s <= 1, 1, s))


def ladder(G, col, sc, top):
    r_ = rung(G[sc].to_numpy(), top); out = {}
    for k_ in range(1, top + 1):
        m_ = r_ == k_
        out[k_] = (G[col].to_numpy()[m_].mean(), int(m_.sum()))
    return out, r_


def top_bottom(G, col, r_, top, nb=2000):
    days, ix = np.unique(G.d.to_numpy(), return_inverse=True); x = G[col].to_numpy()
    mt = r_ == top; mb = r_ == 1
    st = np.bincount(ix, x * mt, len(days)); nt = np.bincount(ix, mt.astype(float), len(days))
    sb = np.bincount(ix, x * mb, len(days)); nbb = np.bincount(ix, mb.astype(float), len(days))
    I = rng.integers(0, len(days), (nb, len(days)))
    bs = st[I].sum(1) / nt[I].sum(1) - sb[I].sum(1) / nbb[I].sum(1)
    return x[mt].mean() - x[mb].mean(), *np.percentile(bs, [Q, 100 - Q])


TOP = 5
VV = F[(F.w == "VERIFY")]
if ((VV.score >= 5)).sum() < 300:
    TOP = 4
print(f"\nTOP rung = {TOP}+  (VERIFY bars at score>=5: {(VV.score >= 5).sum()})")
res = {}
for sc, label in (("score", "BASE 0..7 (registered)"), ("score6", "BASE without A3 0..6 (descriptive)")):
    for col, name in (("adj", "A money: adj book-exit pp"), ("madj", "B move: adj P(+4ATR before −2ATR, 20b) pp")):
        print(f"\n===== {label} · {name} =====")
        for bd in ("ALL", "21-89", "89+"):
            line = f"${bd:6s}"
            for w_ in ("MINE", "VERIFY"):
                G = F[(F.w == w_) & ((F.band == bd) | (bd == "ALL"))]
                lad, r_ = ladder(G, col, sc, TOP)
                rho = pd.Series(list(lad.keys())).corr(pd.Series([v_[0] for v_ in lad.values()]), method="spearman")
                d_, lo, hi = top_bottom(G, col, r_, TOP)
                yrs = {}
                for y in sorted(G.yr.unique()):
                    gy = G[G.yr == y]; ry = rung(gy[sc].to_numpy(), TOP)
                    if (ry == TOP).sum() >= 30: yrs[y] = gy[col].to_numpy()[ry == TOP].mean() - gy[col].to_numpy()[ry == 1].mean()
                rungs = " ".join(f"{k_}{'+' if k_ == TOP else ''}{'≤' if k_ == 1 else ''}:{m:+.2f}(n{nn})" for k_, (m, nn) in lad.items())
                line += f"\n   {w_:6s} {rungs} | top−bottom {d_:+.2f} [{lo:+.2f},{hi:+.2f}] ρ {rho:+.2f} yrs {' '.join(f'{y[2:]}:{v_:+.2f}' for y, v_ in yrs.items())}"
                if sc == "score" and bd == "ALL": res[(col, w_)] = dict(d=d_, lo=lo, hi=hi, rho=rho, yrs=yrs)
            print(line)

print("\n===== VERDICT ($21+, k=2) =====")
for col, nm in (("adj", "A money"), ("madj", "B move")):
    m_, v_ = res[(col, "MINE")], res[(col, "VERIFY")]
    yv = sum(v_["yrs"].get(y, -1) > 0 for y in ("2024", "2025", "2026"))
    ok_ = v_["d"] > 0 and v_["lo"] > 0 and v_["rho"] > 0.6 and m_["d"] > 0 and yv >= 2
    print(f"{nm}: MINE {m_['d']:+.2f} ρ {m_['rho']:+.2f} · VERIFY {v_['d']:+.2f} [{v_['lo']:+.2f},{v_['hi']:+.2f}] ρ {v_['rho']:+.2f} · yrs>0 {yv}/3 → {'PASS' if ok_ else 'NULL'}")

print("\n===== AMD 2026-03-02..04-08 — the motivating case (illustration only) =====")
am = np.flatnonzero((tk == "AMD") & (D >= "2026-03-02") & (D <= "2026-04-08"))
for i in am:
    flags = "".join(("●" if AX[k_][i] else "·") for k_ in AX)
    print(f"{D[i]} {c[i]:7.2f}  BASE {int(score[i])}/7  [{flags}]  (A1 spring · A2 floor💪 · A3 edges · A4 ⚖️ · A5 absorb · A6 base · A7 RS)")
log("done")
