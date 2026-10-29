"""V15_DIGITS_V1 — the sealed run (SPEC.md). V15_DU_V1 design, looped over the digits O, M, C, Δ = M − C, ΔO = O − M."""
import os, sys, json, time
import numpy as np, pandas as pd
from scipy.stats import spearmanr
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); SRC = f"{RO}/v15_du_v1/data/v15_all.parquet"
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book2                                                          # noqa: E402
F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
MINE, VER, HOLD = ("2004-01-02", "2012-12-31"), ("2013-01-02", "2021-12-31"), ("2022-01-03", "2026-10-28")
ALPHA = 0.05 / 20
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book2(first="2004-01-02", last="2026-10-28", hist=F26)
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2
log("frame", n, "eligible", int(bk.ok.sum()))
# ---- Δu by (sym, session)
V = pd.read_parquet(SRC, columns=["sym", "d", "o", "c", "m"])
SYMC, SYMU = pd.factorize(bk.B.sym.to_numpy()); DAYS = np.unique(D); DC = np.searchsorted(DAYS, D)
KEYS = SYMC.astype(np.int64) * 10000 + DC; ORD = np.argsort(KEYS, kind="stable"); SK = KEYS[ORD]
vs = pd.Index(SYMU).get_indexer(V.sym.to_numpy()); vd = V.d.to_numpy().astype(str); vdc = np.searchsorted(DAYS, vd)
okv = (vs >= 0) & (vdc < len(DAYS)); okv[okv] &= DAYS[vdc[okv]] == vd[okv]
q = vs.astype(np.int64) * 10000 + vdc; pos = np.minimum(np.searchsorted(SK, q), len(SK) - 1); hit = okv & (SK[pos] == q)
DIG = {}
for nm, arr in (("O", V.o.to_numpy()), ("M", V.m.to_numpy()), ("C", V.c.to_numpy()), ("D", (V.m - V.c).to_numpy()), ("DO", (V.o - V.m).to_numpy())):
    x = np.full(n, np.nan); x[ORD[pos[hit]]] = arr[hit]; DIG[nm] = x
du = DIG["C"]                                   # availability mask (M can be missing when there are < 3 middle blocks)
del V, vs, vd, vdc, q, pos, KEYS, SK, ORD
log("bars with Δu", int(np.isfinite(du).sum()), "eligible with Δu", int((bk.ok & np.isfinite(du)).sum()))
# ---- shape cell of bar t
o, h, l, c = bk.o, bk.h, bk.l, bk.c
same_prev = np.r_[False, tk[1:] == tk[:-1]]; pc = np.where(same_prev, np.r_[np.nan, c[:-1]], np.nan)
av_prev = np.where(same_prev, np.r_[np.nan, bk.B.avg_vol_20d.to_numpy(float)[:-1]], np.nan)
clv = np.where(h > l, (c - l) / np.where(h > l, h - l, 1), 0.5)
gap = o / pc - 1; vr = bk.B.volume.to_numpy(float) / av_prev
base = bk.ok & np.isfinite(du) & np.isfinite(gap) & np.isfinite(vr) & np.isfinite(A2)
win = lambda w: bk.in_window(np.arange(n), *w)
WM, WV, WH = win(MINE), win(VER), win(HOLD)
q_clv = np.quantile(clv[base & WM], [1 / 3, 2 / 3])
cell = (np.searchsorted(q_clv, clv) * 9 + np.select([gap < -0.005, gap <= 0.005], [0, 1], 2) * 3 + np.select([vr < 0.8, vr <= 1.5], [0, 1], 2))
A2r = np.full(n, np.nan)
for W in (WM, WV, WH):
    m = base & W; cm = pd.Series(A2[m]).groupby(cell[m]).mean()
    A2r[m] = A2[m] - cm.reindex(cell[m]).to_numpy()
def bstat(xa, da, xb, db_, nb=5000, mb=20, seed=20261124, block=True):
    days = np.unique(np.r_[da, db_]); ia, ib = np.searchsorted(days, da), np.searchsorted(days, db_)
    sa, wa = np.bincount(ia, xa, len(days)), np.bincount(ia, None, len(days)).astype(float)
    sb, wb = np.bincount(ib, xb, len(days)), np.bincount(ib, None, len(days)).astype(float)
    rng = np.random.default_rng(seed); N = len(days); out = np.empty(nb)
    for b in range(nb):
        if block:
            idx = np.empty(N, np.int64); i = 0
            while i < N:
                s0 = rng.integers(N); L = rng.geometric(1 / mb); kk = min(L, N - i); idx[i:i + kk] = (s0 + np.arange(kk)) % N; i += kk
        else:
            idx = rng.integers(0, N, N)
        out[b] = sa[idx].sum() / max(wa[idx].sum(), 1e-9) - sb[idx].sum() / max(wb[idx].sum(), 1e-9)
    return float(np.percentile(out, 100 * ALPHA)), float(np.percentile(out, 100 * (1 - ALPHA)))


ALL = {"spec": "SPEC.md (V15_DIGITS_V1)", "digits": {}}
base0 = base.copy()
for DN, du in DIG.items():
    base = base0 & np.isfinite(du)
    cuts = np.quantile(du[base & WM], np.arange(1, 10) / 10)
    p10, p90 = float(cuts[0]), float(cuts[-1])
    dec = np.searchsorted(cuts, du)
    res = {"digit": DN, "n_eligible_with_du": int(base.sum()), "cuts": {"p10": round(p10, 3), "p90": round(p90, 3), "deciles": [round(float(x), 3) for x in cuts]},
           "shape_clv_terciles": [round(float(x), 3) for x in q_clv]}

    # ---- deciding first test (MINE)
    lad = {}
    for nm, W in (("MINE", WM), ("VERIFY", WV), ("HOLDOUT", WH)):
        m = base & W
        lad[nm] = {"A2r": [round(float(x), 3) for x in pd.Series(A2r[m]).groupby(dec[m]).mean()],
                   "A2": [round(float(x), 3) for x in pd.Series(A2[m]).groupby(dec[m]).mean()], "n": [int(x) for x in np.bincount(dec[m], minlength=10)]}
    mm = np.array(lad["MINE"]["A2r"]); rho = float(spearmanr(np.arange(10), mm).correlation)
    stop = bool(abs(mm[9] - mm[0]) < 0.5 or abs(rho) < 0.6)
    res["ladder"] = lad; res["first_test"] = {"D10_minus_D1": round(float(mm[9] - mm[0]), 3), "spearman": round(rho, 3), "STOP": stop}
    log(DN, "first test", res["first_test"])

    # ---- H1 / H2 (two-sided)
    mid = (du > p10) & (du < p90); Y = D.astype("U4")
    arms = {"H1_heavy_close": du >= p90, "H2_heavy_open": du <= p10}
    res["tests"] = {}
    for nm, on in arms.items():
        rec = {}
        for val_nm, val in (("A2r", A2r), ("A2_raw", A2)):
            mv = base & (WM | WV); a, b = mv & on, mv & mid
            dl = float(val[a].mean() - val[b].mean()); sg = np.sign(dl)
            yy = (pd.Series(val[a]).groupby(Y[a]).mean() - pd.Series(val[b]).groupby(Y[b]).mean()).dropna()
            pos = (sg * yy).clip(lower=0); share = float(pos.max() / max(pos.sum(), 1e-9))
            mine = float(val[a & WM].mean() - val[b & WM].mean()); ver = float(val[a & WV].mean() - val[b & WV].mean())
            r = {"n": [int(a.sum()), int(b.sum())], "delta": round(dl, 3), "MINE": round(mine, 3), "VERIFY": round(ver, 3),
                 "years_same_sign": f"{int((sg * yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3), "yearly": {k: round(float(v), 2) for k, v in yy.items()}}
            if val_nm == "A2r":
                # bootstrap on a day-subsample of the middle arm is unnecessary: day sums carry all rows
                lo, hi = bstat(val[a], D[a], val[b], D[b]); lo_d, hi_d = bstat(val[a], D[a], val[b], D[b], block=False)
                bound = lo if dl > 0 else hi; dbound = lo_d if dl > 0 else hi_d
                nd = (len(np.unique(D[a])), len(np.unique(D[b]))); nt = (len(np.unique(tk[a])), len(np.unique(tk[b])))
                ok = (not stop) and abs(dl) >= 0.5 and sg * bound > 0 and np.sign(mine) == np.sign(ver) == sg and int((sg * yy > 0).sum()) >= 12 \
                    and min(nd) >= 200 and min(nt) >= 100 and share <= 0.25
                r.update({"block_bound": round(bound, 3), "day_bound": round(dbound, 3), "days": nd, "tickers": nt,
                          "verdict": "SUPPORTED" if ok else ("WEAK" if (not stop and abs(dl) >= 0.3 and sg * dbound > 0) else "NULL")})
                bands = {}
                for bnd, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89")):
                    aa, bb = a & (bk.band == bnd), b & (bk.band == bnd)
                    bands[bl] = {"n": int(aa.sum()), "delta": round(float(val[aa].mean() - val[bb].mean()), 3)}
                r["by_band"] = bands
                ha, hb = base & WH & on, base & WH & mid
                r["HOLDOUT"] = {"n": int(ha.sum()), "delta": round(float(val[ha].mean() - val[hb].mean()), 3)}
            rec[val_nm] = r
        res["tests"][nm] = rec; log(DN, nm, rec["A2r"]["verdict"], rec["A2r"]["delta"], rec["A2r"]["block_bound"], rec["A2r"]["years_same_sign"])

    ALL["digits"][DN] = res

# ---- descriptive: 3-3 pivot (turn) share by decile, MINE ∪ VERIFY (bar t is a pivot low or high; hindsight label)
lo3 = np.zeros(n, bool); hi3 = np.zeros(n, bool)
for k in (1, 2, 3):
    sp = np.r_[np.full(k, False), tk[k:] == tk[:-k]]; sn = np.r_[tk[:-k] == tk[k:], np.full(k, False)]
    lp = np.r_[np.full(k, np.inf), l[:-k]]; ln = np.r_[l[k:], np.full(k, np.inf)]; hp = np.r_[np.full(k, -np.inf), h[:-k]]; hn = np.r_[h[k:], np.full(k, -np.inf)]
    lo3 = (lo3 if k > 1 else np.ones(n, bool)) & sp & sn & (l < lp) & (l < ln)
    hi3 = (hi3 if k > 1 else np.ones(n, bool)) & sp & sn & (h > hp) & (h > hn)
for DN, du in DIG.items():
    base = base0 & np.isfinite(du); m = base & (WM | WV); piv = (lo3 | hi3)[m]
    cuts = ALL["digits"][DN]["cuts"]["deciles"]; dec = np.searchsorted(cuts, du)
    ALL["digits"][DN]["turn_share_by_decile"] = [round(float(x), 4) for x in pd.Series(piv).groupby(dec[m]).mean()]
    ALL["digits"][DN]["turn_base"] = round(float(piv.mean()), 4)
json.dump(ALL, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
