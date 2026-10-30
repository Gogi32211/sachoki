"""T11_RSI6080_V1 — the sealed run (SPEC.md, e38511f). One run; HOLDOUT descriptive."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book2, verdict_v2                                              # noqa: E402
F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
MINE, VER, HOLD = ("2004-01-02", "2012-12-31"), ("2013-01-02", "2021-12-31"), ("2022-01-03", "2026-10-28")
ALPHA = 0.05 / 3
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book2(first="2004-01-02", last="2026-10-28", hist=F26)
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2; R2 = bk.R2
o, h, l, c = bk.o, bk.h, bk.l, bk.c
log("frame", n, "eligible", int(bk.ok.sum()))

# ---- TZ codes from the stitched DB (shape-checked)
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, open o, high hi, low lo, close cl"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2004-01-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) WHERE code IS NOT NULL""").fetchdf()
log("db bars with code", len(X))
TKU, TKC = np.unique(tk, return_inverse=True); DAYS = np.unique(D); DC = np.searchsorted(DAYS, D)
KEYS = TKC.astype(np.int64) * 10000 + DC; ORD = np.argsort(KEYS, kind="stable"); SK = KEYS[ORD]
xt = np.searchsorted(TKU, X.ticker.to_numpy()); xt_ok = (xt < len(TKU)); xt_ok[xt_ok] &= TKU[xt[xt_ok]] == X.ticker.to_numpy()[xt_ok]
xd = X.d.to_numpy().astype(str); xdc = np.searchsorted(DAYS, xd); xd_ok = xdc < len(DAYS); xd_ok[xd_ok] &= DAYS[xdc[xd_ok]] == xd[xd_ok]
q = xt.astype(np.int64) * 10000 + xdc; pos = np.minimum(np.searchsorted(SK, q), len(SK) - 1); hit = xt_ok & xd_ok & (SK[pos] == q)
fi = ORD[pos[hit]]
sh_ok = (np.abs(X.cl.to_numpy()[hit] / X.o.to_numpy()[hit] - c[fi] / o[fi]) < 1e-3) & (np.abs(X.hi.to_numpy()[hit] / X.lo.to_numpy()[hit] - h[fi] / l[fi]) < 1e-3)
CODE = np.full(n, "", dtype=object); CODE[fi[sh_ok]] = X.code.to_numpy()[hit][sh_ok]
del X, q, pos, KEYS, SK, ORD
CODE = CODE.astype("U4")
rsi = bk.B.rsi_14.to_numpy(float)
same_prev = np.r_[False, tk[1:] == tk[:-1]]; prev_code = np.where(same_prev, np.r_[[""], CODE[:-1]], "")
pc = np.where(same_prev, np.r_[np.nan, c[:-1]], np.nan); av_prev = np.where(same_prev, np.r_[np.nan, bk.B.avg_vol_20d.to_numpy(float)[:-1]], np.nan)
clv = np.where(h > l, (c - l) / np.where(h > l, h - l, 1), 0.5); gap = o / pc - 1; vr = bk.B.volume.to_numpy(float) / av_prev
U = bk.ok & (CODE != "") & np.isfinite(A2) & np.isfinite(rsi) & np.isfinite(gap) & np.isfinite(vr)
win = lambda w: bk.in_window(np.arange(n), *w)
WM, WV, WH = win(MINE), win(VER), win(HOLD)
cov = {w: {"eligible": int((bk.ok & np.isfinite(A2) & W).sum()), "with_code": int((U & W).sum())} for w, W in (("MINE", WM), ("VERIFY", WV), ("HOLDOUT", WH))}
cov["shape_check_pass_share"] = round(float(sh_ok.mean()), 4)
log("coverage", cov)
Z = (rsi >= 60) & (rsi < 80); T11 = CODE == "T11"; T10 = CODE == "T10"
E = U & T11 & Z; C10 = U & T10 & Z; ZU = U & Z
# ---- A2r (shape cell over U within each window)
q_clv = np.quantile(clv[U & WM], [1 / 3, 2 / 3])
cell = np.searchsorted(q_clv, clv) * 9 + np.select([gap < -0.005, gap <= 0.005], [0, 1], 2) * 3 + np.select([vr < 0.8, vr <= 1.5], [0, 1], 2)
A2r = np.full(n, np.nan)
for W in (WM, WV, WH):
    m = U & W; cm = pd.Series(A2[m]).groupby(cell[m]).mean(); A2r[m] = A2[m] - cm.reindex(cell[m]).to_numpy()
res = {"spec": "SPEC.md (e38511f)", "coverage": cov, "clv_terciles": [round(float(x), 3) for x in q_clv]}

# ---- deciding first test
ft = float(A2[E & WM].mean() - A2[ZU & WM].mean())
stop = ft < 0.5
res["first_test"] = {"MINE_E_A2": round(float(A2[E & WM].mean()), 3), "MINE_zone_A2": round(float(A2[ZU & WM].mean()), 3),
                     "delta": round(ft, 3), "n_E": int((E & WM).sum()), "STOP": bool(stop)}
log("first test", res["first_test"])


def contrast(xa, da, xb, db_, alpha, nb=5000, mb=20, seed=20261124, block=True):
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
    return float(np.percentile(out, 100 * alpha))


MV = WM | WV; Y = D.astype("U4"); res["tests"] = {}
# H1 / H3: mean-of-events verdicts
for nm, val in (("H1_A2", A2), ("H3_A2r", A2r)):
    m = E & MV; r = verdict_v2(val[m], D[m], tk[m], ALPHA, mine_sign=np.sign(np.nanmean(val[E & WM])))
    r["MINE"] = round(float(np.nanmean(val[E & WM])), 3); r["VERIFY"] = round(float(np.nanmean(val[E & WV])), 3)
    r["HOLDOUT"] = round(float(np.nanmean(val[E & WH])), 3); r["n_HOLDOUT"] = int((E & WH).sum())
    r["yearly"] = {k: round(float(v), 2) for k, v in pd.Series(val[m]).groupby(Y[m]).mean().items()}
    if stop or not (r["MINE"] > 0 and r["VERIFY"] > 0):
        r["verdict"] = "NULL" if stop else ("WEAK" if r["verdict"] in ("SUPPORTED", "WEAK") and r["mean"] >= 0.3 else "NULL")
    res["tests"][nm] = r; log(nm, r["verdict"], "mean", r["mean"], "bound", r["block_bound"], "M/V/H", r["MINE"], r["VERIFY"], r["HOLDOUT"], "yrs", r["years_sign"])
# H2: E vs T10 same zone
a, b = E & MV, C10 & MV
dl = float(A2[a].mean() - A2[b].mean())
yy = (pd.Series(A2[a]).groupby(Y[a]).mean() - pd.Series(A2[b]).groupby(Y[b]).mean()).dropna()
pos_ = yy.clip(lower=0); share = float(pos_.max() / max(pos_.sum(), 1e-9))
mine = float(A2[a & WM].mean() - A2[b & WM].mean()); ver = float(A2[a & WV].mean() - A2[b & WV].mean())
bound = contrast(A2[a], D[a], A2[b], D[b], ALPHA); dbound = contrast(A2[a], D[a], A2[b], D[b], ALPHA, block=False)
nd = (len(np.unique(D[a])), len(np.unique(D[b]))); nt = (len(np.unique(tk[a])), len(np.unique(tk[b])))
ok = (not stop) and dl >= 0.5 and bound > 0 and mine > 0 and ver > 0 and int((yy > 0).sum()) >= 12 and share <= 0.25 and min(nd) >= 200 and min(nt) >= 100
r = {"n": [int(a.sum()), int(b.sum())], "delta": round(dl, 3), "MINE": round(mine, 3), "VERIFY": round(ver, 3), "block_bound": round(bound, 3), "day_bound": round(dbound, 3),
     "years_pos": f"{int((yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3), "days": nd, "tickers": nt,
     "HOLDOUT": round(float(A2[E & WH].mean() - A2[C10 & WH].mean()), 3), "yearly": {k: round(float(v), 2) for k, v in yy.items()},
     "verdict": "SUPPORTED" if ok else ("WEAK" if (not stop and dl >= 0.3 and dbound > 0) else "NULL")}
res["tests"]["H2_vs_T10"] = r; log("H2_vs_T10", r["verdict"], r["delta"], r["block_bound"], r["years_pos"], "H", r["HOLDOUT"])

# ---- descriptive
d = {}
bands = {"50-60": (50, 60), "60-70": (60, 70), "70-80": (70, 80), "80+": (80, 101), "<50": (0, 50)}
for w, W in (("MINE", WM), ("VERIFY", WV), ("HOLDOUT", WH)):
    d[w] = {}
    for bn, (lo_, hi_) in bands.items():
        zz = (rsi >= lo_) & (rsi < hi_)
        e, t10, zu = U & T11 & zz & W, U & T10 & zz & W, U & zz & W
        d[w][bn] = {"n": int(e.sum()), "A2": round(float(A2[e].mean()), 3), "A2r": round(float(A2r[e].mean()), 3), "R2": round(float(R2[e].mean()), 3),
                    "zone_A2": round(float(A2[zu].mean()), 3), "T10_A2": round(float(A2[t10].mean()), 3)}
res["rsi_bands"] = d
pb = {}
for bnd, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89")):
    e = E & MV & (bk.band == bnd); t = C10 & MV & (bk.band == bnd)
    pb[bl] = {"n": int(e.sum()), "A2": round(float(A2[e].mean()), 3), "A2r": round(float(A2r[e].mean()), 3), "vs_T10": round(float(A2[e].mean() - A2[t].mean()), 3)}
res["price_bands_MV"] = pb
zt = prev_code == "Z11"
res["Z11_prev"] = {k: {"n": int(m.sum()), "A2": round(float(A2[m].mean()), 3), "A2r": round(float(A2r[m].mean()), 3)}
                   for k, m in (("prev_Z11", E & MV & zt), ("no_prev_Z11", E & MV & ~zt))}
dd = pd.Series(1, index=D[E & MV]).groupby(level=0).size()
big = np.isin(D, dd.index[dd >= 5].to_numpy())
res["clustering"] = {"days": int(len(dd)), "median_per_day": float(dd.median()), "share_on_days_ge5": round(float((E & MV & big).sum() / (E & MV).sum()), 3),
                     "A2_days_ge5": round(float(A2[E & MV & big].mean()), 3), "A2_days_lt5": round(float(A2[E & MV & ~big].mean()), 3)}
res["raw_R2"] = {"E_MV": round(float(R2[E & MV].mean()), 3), "zone_MV": round(float(R2[ZU & MV].mean()), 3), "median_E_MV": round(float(np.nanmedian(R2[E & MV])), 3)}
res["median_A2_E_MV"] = round(float(np.nanmedian(A2[E & MV])), 3)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
