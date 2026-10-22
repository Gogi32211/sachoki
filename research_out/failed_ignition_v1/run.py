"""FAILED_IGNITION_V1 — sealed (k=2). VERIFY read once. usage: python run.py <seal16>"""
import os, sys, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; MINE = ("2021-10-01", "2023-12-31"); VER = ("2024-01-01", "2026-07-20")
K = 2; Q = 0.05 / K / 2 * 100; rng = np.random.default_rng(20261022)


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
def find_seq(c, l, atr, ign, fail, starts, ends, out):
    """out[t] = f+1 index of the failure for the FIRST qualifying second ignition t per f, else -1"""
    for s, e in zip(starts, ends):
        for f in range(s + 21, e - 6):
            if not (ign[f] and fail[f + 1]): continue
            pre_lo = 1e18
            for j in range(f - 20, f): pre_lo = min(pre_lo, l[j])
            floor = pre_lo - 0.5 * atr[f]
            run_lo = l[f + 1]
            for t in range(f + 2, min(f + 18, e)):
                if t >= f + 5 and ign[t] and c[t] >= c[f] and run_lo >= floor:
                    out[t] = f + 1
                    break
                run_lo = min(run_lo, l[t])
                if run_lo < floor: break


a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av,
    coalesce(vol_bucket,'') vb FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts); D = B.d.to_numpy()
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
same1 = np.r_[False, tk[1:] == tk[:-1]]
prev_c = np.r_[np.nan, c[:-1]]; prev_atrp = np.r_[np.nan, atrp[:-1]]
volhi = np.isin(B.vb.to_numpy(), ["B", "VB"])
ret = c / prev_c - 1
ign = same1 & volhi & (ret >= 1.5 * prev_atrp)
gain_prev = np.r_[np.nan, c[:-1] - np.r_[np.nan, c[:-2]]]          # c[f] - c[f-1] seen from f+1
fail = same1 & volhi & (ret <= -1.5 * prev_atrp) & ((prev_c - c) >= 0.75 * gain_prev)
fail &= np.r_[False, ign[:-1]]                                     # the day before was an ignition
ign = np.nan_to_num(ign).astype(np.bool_); fail = np.nan_to_num(fail).astype(np.bool_)
seq_ix = np.full(n, -1, np.int64)
find_seq(c, l, atr, ign, fail, starts.astype(np.int64), ends.astype(np.int64), seq_ix)
seq = seq_ix >= 0
fep = np.zeros(n, bool); fep[np.flatnonzero(fail) - 1] = True      # j where IGN(j) & FAIL(j+1)
recent_fail = np.zeros(n, bool)
for k in range(1, 21):
    sh = np.zeros(n, bool); sh[k:] = fep[:-k]; recent_fail |= sh & np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
plain = ign & ~recent_fail
liq = (c >= 8) & (c * B.av.to_numpy(float) >= 3e6)
ok = liq & (D >= MINE[0]) & (D <= VER[1]) & np.isfinite(atrp) & (np.arange(n) + 2 < ends_of)
EXC = {"AMD": ("2026-03", "2026-04"), "RGTI": ("2025-08", "2025-09"), "RKLB": ("2026-03", "2026-04"), "OKLO": ("2025-08", "2025-09"), "RDW": ("2026-04", "2026-05")}
mon = pd.Series(D).str[:7].to_numpy()
exc = np.zeros(n, bool)
for t_, ms in EXC.items(): exc |= (tk == t_) & np.isin(mon, ms)
motiv = np.flatnonzero(seq & exc)
print("motivating episodes that fire (sanity):", [(tk[i], D[i]) for i in motiv])


def dedup(mask):
    keep, last = [], {}
    for i in np.flatnonzero(mask):
        if i - last.get(tk[i], -99) > 10: keep.append(i); last[tk[i]] = i
    return np.array(keep, dtype=np.int64)


iS = dedup(seq & ok & ~exc); iP = dedup(plain & ok & ~exc)
log(f"SEQ {len(iS)} · PLAIN {len(iP)}")
band = np.where(c >= 89, "89+", np.where(c >= 21, "21-89", "8-21")); win = np.where(D <= MINE[1], "MINE", "VERIFY")
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda ix: np.searchsorted(qs, atrp[ix])
cr = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100
C = pd.DataFrame({"w": win[ctrl], "d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": cr}).dropna()
cm = C.groupby(["w", "d", "b", "q"]).r.mean()


def frame(ix, cell):
    r_ = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ix]) * 100
    F = pd.DataFrame({"i": ix, "cell": cell, "ticker": tk[ix], "d": D[ix], "w": win[ix], "band": band[ix], "atrp": atrp[ix], "ret": r_})
    F["adj"] = F.ret - cm.reindex(pd.MultiIndex.from_arrays([F.w, F.d, F.band, aq(ix)])).to_numpy()
    F["yr"] = F.d.str[:4]; return F[F.adj.notna()]


F = pd.concat([frame(iS, "SEQ"), frame(iP, "PLAIN")], ignore_index=True)
F["blen"] = np.where(F.cell == "SEQ", F.i - np.array([seq_ix[i] for i in F.i]) - 1, -1)
log("scored", len(F))


def ci1(G, nb=2000):
    days, ix = np.unique(G.d.to_numpy(), return_inverse=True); x = G.adj.to_numpy()
    sx = np.bincount(ix, x); nx = np.bincount(ix); I = rng.integers(0, len(days), (nb, len(days)))
    return x.mean(), *np.percentile(sx[I].sum(1) / nx[I].sum(1), [Q, 100 - Q])


def ci2(G, nb=2000):
    days, ix = np.unique(G.d.to_numpy(), return_inverse=True); x = G.adj.to_numpy()
    ma = (G.cell == "SEQ").to_numpy(); mb = ~ma
    sa = np.bincount(ix, x * ma, len(days)); na = np.bincount(ix, ma.astype(float), len(days))
    sb = np.bincount(ix, x * mb, len(days)); nbb = np.bincount(ix, mb.astype(float), len(days))
    I = rng.integers(0, len(days), (nb, len(days)))
    return x[ma].mean() - x[mb].mean(), *np.percentile(sa[I].sum(1) / na[I].sum(1) - sb[I].sum(1) / nbb[I].sum(1), [Q, 100 - Q])


def desc(x):
    x = np.asarray(x, float); return f"mean {x.mean():+6.2f} med {np.median(x):+6.2f} win {100*(x>0).mean():4.1f}%"


res = {}
print("\n===== levels (raw book exit) =====")
for w_ in ("MINE", "VERIFY"):
    for cell in ("SEQ", "PLAIN"):
        G = F[(F.w == w_) & (F.cell == cell)]
        print(f"{w_:6s} {cell:5s} n {len(G):6d} raw {desc(G.ret)} · adj {G.adj.mean():+.2f}")
print("\n===== TEST A · mean adj(SEQ) vs matched control  |  TEST B · SEQ − PLAIN =====")
for w_ in ("MINE", "VERIFY"):
    G = F[F.w == w_]; GS = G[G.cell == "SEQ"]
    if len(GS) < 200:
        print(f"{w_}: THIN ({len(GS)})"); continue
    a_ = ci1(GS); b_ = ci2(G)
    yA = {y: g.adj.mean() for y, g in GS.groupby("yr") if len(g) >= 30}
    yB = {y: g[g.cell == "SEQ"].adj.mean() - g[g.cell == "PLAIN"].adj.mean() for y, g in G.groupby("yr") if (g.cell == "SEQ").sum() >= 30}
    res[("A", w_)] = (*a_, yA); res[("B", w_)] = (*b_, yB)
    print(f"{w_:6s} A {a_[0]:+.2f} [{a_[1]:+.2f},{a_[2]:+.2f}] yrs {' '.join(f'{y[2:]}:{v:+.2f}' for y, v in yA.items())}")
    print(f"{w_:6s} B {b_[0]:+.2f} [{b_[1]:+.2f},{b_[2]:+.2f}] yrs {' '.join(f'{y[2:]}:{v:+.2f}' for y, v in yB.items())}")
print("\n===== descriptive (VERIFY, SEQ adj / SEQ−PLAIN) =====")
V = F[F.w == "VERIFY"]
for lab, fn in (("$8-21", lambda G: G.band == "8-21"), ("$21-89", lambda G: G.band == "21-89"), ("$89+", lambda G: G.band == "89+"),
                ("ATR<4%", lambda G: G.atrp < 0.04), ("ATR 4-7%", lambda G: (G.atrp >= 0.04) & (G.atrp < 0.07)), ("ATR 7%+", lambda G: G.atrp >= 0.07)):
    G = V[fn(V).to_numpy()]; S = G[G.cell == "SEQ"]; P = G[G.cell == "PLAIN"]
    print(f"{lab:8s} SEQ n {len(S):4d} adj {S.adj.mean():+.2f} · PLAIN n {len(P):6d} adj {P.adj.mean():+.2f} · Δ {S.adj.mean() - P.adj.mean():+.2f}")
S_all = F[F.cell == "SEQ"]
for lab, m in (("base 3-5", S_all.blen <= 5), ("base 6-10", (S_all.blen >= 6) & (S_all.blen <= 10)), ("base 11-15", S_all.blen >= 11)):
    G = S_all[m.to_numpy()]
    print(f"{lab:10s} n {len(G):4d} adj MINE {G[G.w == 'MINE'].adj.mean():+.2f} VERIFY {G[G.w == 'VERIFY'].adj.mean():+.2f}")
print("events per year (SEQ):", S_all.groupby("yr").size().to_dict())
print("worst SEQ failures (VERIFY, raw):", S_all[S_all.w == "VERIFY"].nsmallest(8, "ret")[["ticker", "d", "ret"]].round(1).values.tolist())
print("\n===== VERDICT ($8+, k=2) =====")
for t_ in ("A", "B"):
    if (t_, "MINE") not in res or (t_, "VERIFY") not in res:
        print(t_, "THIN — no verdict"); continue
    m_, v_ = res[(t_, "MINE")], res[(t_, "VERIFY")]
    yv = sum(v_[3].get(y, -1) > 0 for y in ("2024", "2025", "2026"))
    ok_ = v_[0] > 0 and v_[1] > 0 and m_[0] > 0 and yv >= 2
    print(f"{t_}: MINE {m_[0]:+.2f} · VERIFY {v_[0]:+.2f} [{v_[1]:+.2f},{v_[2]:+.2f}] · VERIFY yrs>0 {yv}/3 → {'PASS' if ok_ else 'NULL'}")
log("done")
