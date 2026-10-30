"""CONF20_V1 — the sealed run (SPEC.md, c56b838). Pass 1 features → disk; pass 2 TRAIN selection (Gram-based L1 + OLS);
pass 3 score all eligible bars; evaluation on TEST; HOLDOUT descriptive."""
import os, sys, json, time, glob
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from book2 import Book2, block_bound                                             # noqa: E402
import conf_score as cs                                                          # noqa: E402
F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
ERAS = {"TRAIN": ("2004-01-02", "2012-12-31"), "TEST": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
ALPHA = 0.05 / 3; SEED = 20261030
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book2(first="2004-01-02", last="2026-10-28", hist=F26)
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2; o, h, l, c = bk.o, bk.h, bk.l, bk.c
idx = np.arange(n); ERA = np.full(n, -1, np.int8)
for k_, (nm, r) in enumerate(ERAS.items()): ERA[bk.in_window(idx, *r)] = k_
ELIG = bk.ok & np.isfinite(A2) & (ERA >= 0)
TKU, TKC = np.unique(tk, return_inverse=True); DAYS = np.unique(D); DC = np.searchsorted(DAYS, D)
KEYS = TKC.astype(np.int64) * 10000 + DC; ORD = np.argsort(KEYS, kind="stable"); SK = KEYS[ORD]; del KEYS
log("frame", n, "eligible in eras", int(ELIG.sum()))

FEATS = sorted(set(cs.cells().a) | set(cs.cells().b)); NF = len(FEATS)
raw = cs.needed_raw_columns(include_ext=False)
rawsel = ", ".join(f'coalesce(CAST("{x}" AS TINYINT),0) AS "{x}"' for x in raw)
SEL = (f"ticker, CAST(date AS VARCHAR)[:10] d, open, high, low, close, rsi_14, cci_20, coalesce(t_sig,'') tt, coalesce(z_sig,'') zz, "
       f"coalesce(l_sig,'') ll, coalesce(bar_gap_class,'') gap, coalesce(vol_bucket,'') vb, coalesce(wyc_phase,'') wp, "
       f"coalesce(setup_tokens,'') sut, coalesce(context_tokens,'') cxt, {rawsel}")

# ---- pass 1: features of eligible rows → disk
FD = f"{H}/data/feat"
if not glob.glob(f"{FD}_*.parquet"):
    con = duckdb.connect(); con.execute("SET memory_limit='5GB'"); con.execute("SET threads=6")
    con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS hh (READ_ONLY)")
    con.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
    TK = [r[0] for r in con.execute("SELECT DISTINCT ticker FROM (SELECT ticker FROM hh.bars WHERE universe<>'index' UNION SELECT ticker FROM p.bars WHERE universe<>'index') ORDER BY 1").fetchall()]
    CH = 400
    for k in range(0, len(TK), CH):
        con.execute("CREATE OR REPLACE TEMP TABLE tl AS SELECT unnest(?) ticker", [TK[k:k + CH]])
        df = con.execute(f"""SELECT * FROM (
            SELECT {SEL} FROM hh.bars WHERE universe<>'index' AND date<='2021-12-31' AND ticker IN (SELECT ticker FROM tl)
              QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe)=1
            UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01' AND ticker IN (SELECT ticker FROM tl)
              QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe)=1) ORDER BY ticker, d""").fetchdf()
        if not len(df): continue
        F = cs.build_features(df, set(FEATS))
        tick = df.ticker.to_numpy(); dd = df.d.to_numpy().astype(str)
        xt = np.searchsorted(TKU, tick); okt = xt < len(TKU); okt[okt] &= TKU[xt[okt]] == tick[okt]
        xdc = np.searchsorted(DAYS, dd); okd = xdc < len(DAYS); okd[okd] &= DAYS[xdc[okd]] == dd[okd]
        q = xt.astype(np.int64) * 10000 + xdc; pos = np.minimum(np.searchsorted(SK, q), len(SK) - 1); hit = okt & okd & (SK[pos] == q)
        fi = np.where(hit, ORD[pos], -1); j = np.maximum(fi, 0)
        shp = hit & (np.abs(df.close.to_numpy() / df.open.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(df.high.to_numpy() / df.low.to_numpy() - h[j] / l[j]) < 1e-3)
        keep = shp.copy(); keep[keep] &= ELIG[fi[keep]]
        out = pd.DataFrame({"fi": fi[keep]})
        for m_, f in enumerate(FEATS): out[f"f{m_}"] = F[f][keep].astype(np.uint8)
        out.to_parquet(f"{FD}_{k // CH:03d}.parquet", index=False)
        if (k // CH) % 6 == 0: log("pass1 chunk", k // CH, "rows kept", int(keep.sum()))
    con.close()
files = sorted(glob.glob(f"{FD}_*.parquet")); log("pass1 files", len(files))

# ---- pass 2: TRAIN sample, Gram-based L1 stability selection
rng = np.random.default_rng(SEED); parts = []
for f in files:
    x = pd.read_parquet(f); x = x[ERA[x.fi.to_numpy()] == 0]
    parts.append(x[rng.random(len(x)) < 0.30])
TR = pd.concat(parts, ignore_index=True); del parts
X = TR[[f"f{m}" for m in range(NF)]].to_numpy(np.float32); fi_tr = TR.fi.to_numpy(); del TR
y = A2[fi_tr].astype(np.float64); lo_, hi_ = np.percentile(y, [1, 99]); y = np.clip(y, lo_, hi_)
prev = X.mean(0); usable = prev >= 0.002
yr = D[fi_tr].astype("U4"); dtr = D[fi_tr]
log("TRAIN sample", X.shape, "usable features", int(usable.sum()))


YEARS = sorted(set(yr)); XU = X[:, usable]
SY = {}; 
for ys in YEARS:
    m_ = yr == ys; Xm = XU[m_].astype(np.float64); SY[ys] = (Xm.T @ Xm, Xm.sum(0), int(m_.sum()))
del Xm


def moments(yy):
    """per-year X'y and y sums for a target vector"""
    return {ys: (XU[yr == ys].astype(np.float64).T @ yy[yr == ys], float(yy[yr == ys].sum())) for ys in YEARS}


def fold_stats(drop, MY):
    S = sum(SY[ys][0] for ys in YEARS if ys != drop); sx = sum(SY[ys][1] for ys in YEARS if ys != drop); nn = sum(SY[ys][2] for ys in YEARS if ys != drop)
    xy = sum(MY[ys][0] for ys in YEARS if ys != drop); sy = sum(MY[ys][1] for ys in YEARS if ys != drop)
    mu = sx / nn; G = S / nn - np.outer(mu, mu); cvec = xy / nn - mu * (sy / nn)
    return G, cvec


from numba import njit


@njit(cache=False)
def cd_lasso(G, cvec, alpha, iters=500):
    p = len(cvec); b = np.zeros(p)
    for _ in range(iters):
        bmax = 0.0
        for jj in range(p):
            if G[jj, jj] <= 0: continue
            r = cvec[jj] - G[jj] @ b + G[jj, jj] * b[jj]
            nb = np.sign(r) * max(abs(r) - alpha, 0.0) / G[jj, jj]
            bmax = max(bmax, abs(nb - b[jj])); b[jj] = nb
        if bmax < 1e-8: break
    return b


def select(G, cvec):
    lo_a, hi_a = 1e-7, float(np.abs(cvec).max()); b = None
    for _ in range(50):
        a = np.sqrt(lo_a * hi_a); b = cd_lasso(G, cvec, a); nz = int((b != 0).sum())
        if 25 <= nz <= 35: break
        if nz > 35: lo_a = a
        else: hi_a = a
    return b


def fit_model(yy, label):
    MY = moments(yy); sel_count = np.zeros(XU.shape[1]); coef_sum = np.zeros(XU.shape[1])
    for ys in YEARS:
        G, cvec = fold_stats(ys, MY); b = select(G, cvec); sel_count += (b != 0); coef_sum += np.abs(b)
    stable = np.flatnonzero(sel_count >= 7)
    order = stable[np.argsort(-coef_sum[stable])][:20]
    G, cvec = fold_stats(None, MY)
    beta = np.linalg.solve(G[np.ix_(order, order)] + 1e-9 * np.eye(len(order)), cvec[order]) if len(order) else np.array([])
    uidx = np.flatnonzero(usable)[order]
    log(label, "selected", len(order), "stable", len(stable))
    return uidx, beta, sel_count[order]


sel, beta, cnt = fit_model(y, "MODEL")
model = [{"feature": FEATS[s], "beta": round(float(b), 4), "folds": int(k), "train_prevalence": round(float(prev[s]), 4)} for s, b, k in zip(sel, beta, cnt)]
placebos = []
for pk in range(5):
    yp = y.copy(); pr = np.random.default_rng(SEED + 100 + pk)
    # within-date permutation (vectorised): sort by date, shuffle inside each date block
    order_d = np.argsort(dtr, kind="stable"); dsorted = dtr[order_d]; starts = np.r_[0, np.flatnonzero(dsorted[1:] != dsorted[:-1]) + 1, len(dsorted)]
    keyr = pr.random(len(yp)); perm = np.lexsort((keyr[order_d], dsorted)); yp[order_d] = y[order_d][perm]
    placebos.append(fit_model(yp, f"PLACEBO{pk}")[:2])
del X, XU

# ---- pass 3: scores for all eligible rows
need = sorted(set(sel) | {s for ps, _ in placebos for s in ps})
SC = np.full(n, np.nan); PS = [np.full(n, np.nan) for _ in placebos]
for f in files:
    x = pd.read_parquet(f, columns=["fi"] + [f"f{m}" for m in need]); fi = x.fi.to_numpy()
    SC[fi] = sum(float(b) * x[f"f{s}"].to_numpy() for s, b in zip(sel, beta))
    for pi_, (ps, pb) in enumerate(placebos): PS[pi_][fi] = sum(float(b) * x[f"f{s}"].to_numpy() for s, b in zip(ps, pb)) if len(ps) else 0.0
log("scored", int(np.isfinite(SC).sum()))
M = np.isfinite(SC) & ELIG


def daily_ic(score, mask):
    df = pd.DataFrame({"d": D[mask], "s": score[mask], "y": A2[mask]})
    df["rs"] = df.groupby("d").s.rank(); df["ry"] = df.groupby("d").y.rank()
    g = df.groupby("d"); cnt_ = g.size()
    cov = g.apply(lambda z: np.corrcoef(z.rs, z.ry)[0, 1] if len(z) > 20 and z.rs.std() > 0 else np.nan, include_groups=False)
    return cov.dropna()


res = {"spec": "SPEC.md (c56b838)", "model": model, "n_usable_features": int(usable.sum())}
trs = SC[M & (ERA == 0)]; p10, p90 = np.percentile(trs, [10, 90]); res["cuts_train"] = {"p10": round(float(p10), 4), "p90": round(float(p90), 4)}
TOP, BOT = M & (SC >= p90), M & (SC <= p10)
mean = lambda m: float(np.nanmean(A2[m]))
res["shares"] = {e: {"top": round(float(TOP[M & (ERA == k)].mean()), 4), "bottom": round(float(BOT[M & (ERA == k)].mean()), 4)} for k, e in enumerate(ERAS)}
sp_tr = mean(TOP & (ERA == 0)) - mean(BOT & (ERA == 0)); stop = sp_tr < 1.0
res["first_test"] = {"TRAIN_top_minus_bottom": round(sp_tr, 3), "STOP": bool(stop)}; log("first test", res["first_test"])

ic = {e: daily_ic(SC, M & (ERA == k)) for k, e in enumerate(ERAS)}
icp = [daily_ic(P, np.isfinite(P) & ELIG & (ERA == 1)).mean() for P in PS]
icT = ic["TEST"]; yrs = icT.groupby(icT.index.str[:4]).mean()
bnd = block_bound(icT.to_numpy(), icT.index.to_numpy(), ALPHA, +1)
h1 = (not stop) and icT.mean() > 0 and bnd > 0 and int((yrs > 0).sum()) >= 6 and icT.mean() > max(icp)
res["tests"] = {"H1_IC": {"TEST_mean_IC": round(float(icT.mean()), 4), "block_bound": round(bnd, 4), "years_pos": f"{int((yrs > 0).sum())}/{len(yrs)}",
                          "yearly": {k: round(float(v), 4) for k, v in yrs.items()}, "placebo_TEST_IC": [round(float(v), 4) for v in icp],
                          "TRAIN_IC": round(float(ic["TRAIN"].mean()), 4), "HOLDOUT_IC": round(float(ic["HOLDOUT"].mean()), 4), "verdict": "PASS" if h1 else "FAIL"}}
log("H1", res["tests"]["H1_IC"])
Y = D.astype("U4"); ALLT = M & (ERA == 1)


def contrast(xa, da, xb, db_, q, nb=5000, mb=20, seed=20261124):
    days = np.unique(np.r_[da, db_]); ia, ib = np.searchsorted(days, da), np.searchsorted(days, db_)
    sa, wa = np.bincount(ia, xa, len(days)), np.bincount(ia, None, len(days)).astype(float)
    sb, wb = np.bincount(ib, xb, len(days)), np.bincount(ib, None, len(days)).astype(float)
    r_ = np.random.default_rng(seed); N = len(days); out = np.empty(nb)
    for b in range(nb):
        ix = np.empty(N, np.int64); i = 0
        while i < N:
            s0 = r_.integers(N); L = r_.geometric(1 / mb); kk = min(L, N - i); ix[i:i + kk] = (s0 + np.arange(kk)) % N; i += kk
        out[b] = sa[ix].sum() / max(wa[ix].sum(), 1e-9) - sb[ix].sum() / max(wb[ix].sum(), 1e-9)
    return float(np.percentile(out, q))


for nm, arm, side in (("H2_top_decile", TOP, +1), ("H3_bottom_decile", BOT, -1)):
    A_ = arm & ALLT; dl = mean(A_) - mean(ALLT)
    yy = (pd.Series(A2[A_]).groupby(Y[A_]).mean() - pd.Series(A2[ALLT]).groupby(Y[ALLT]).mean()).dropna()
    q = 100 * ALPHA if side > 0 else 100 * (1 - ALPHA)
    bd = contrast(A2[A_], D[A_], A2[ALLT], D[ALLT], q)
    ok = (not stop) and side * dl >= 0.5 and side * bd > 0 and int((side * yy > 0).sum()) >= 6
    res["tests"][nm] = {"n": int(A_.sum()), "TEST_delta": round(dl, 3), "block_bound": round(bd, 3), "years_claimed": f"{int((side * yy > 0).sum())}/{len(yy)}",
                        "TRAIN_delta": round(mean(arm & M & (ERA == 0)) - mean(M & (ERA == 0)), 3), "HOLDOUT_delta": round(mean(arm & M & (ERA == 2)) - mean(M & (ERA == 2)), 3),
                        "yearly": {k: round(float(v), 2) for k, v in yy.items()}, "verdict": "PASS" if ok else "FAIL"}
    log(nm, {k: v for k, v in res["tests"][nm].items() if k != "yearly"})
cuts = np.unique(np.percentile(trs, np.arange(10, 100, 10))); BIN = np.searchsorted(cuts, SC, side="right")
res["ladder"] = {e: {int(b): round(mean(M & (ERA == k) & (BIN == b)), 3) for b in range(len(cuts) + 1) if (M & (ERA == k) & (BIN == b)).any()} for k, e in enumerate(ERAS)}
res["price_bands_TEST"] = {bl: {"top": round(mean(TOP & ALLT & (bk.band == b)) - mean(ALLT & (bk.band == b)), 3), "bottom": round(mean(BOT & ALLT & (bk.band == b)) - mean(ALLT & (bk.band == b)), 3)}
                           for b, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89"))}
ocp = f"{RO}/conf_hist_v1/data/conf_hist.parquet"
if os.path.exists(ocp):
    OX = pd.read_parquet(ocp, columns=["ticker", "d", "conf"]); otk = OX.ticker.to_numpy(); od = OX.d.to_numpy().astype(str)
    xt = np.searchsorted(TKU, otk); okt = xt < len(TKU); okt[okt] &= TKU[xt[okt]] == otk[okt]
    xdc = np.searchsorted(DAYS, od); okd = xdc < len(DAYS); okd[okd] &= DAYS[xdc[okd]] == od[okd]
    q2 = xt.astype(np.int64) * 10000 + xdc; pos = np.minimum(np.searchsorted(SK, q2), len(SK) - 1); hit = okt & okd & (SK[pos] == q2)
    OC = np.full(n, np.nan); OC[ORD[pos[hit]]] = OX.conf.to_numpy()[hit]; del OX
    res["old_CONF_IC"] = {e: round(float(daily_ic(OC, np.isfinite(OC) & M & (ERA == k)).mean()), 4) for k, e in enumerate(ERAS)}
    res["corr_new_old_TEST"] = round(float(pd.Series(SC[ALLT]).corr(pd.Series(OC[ALLT]))), 3)
res["verdict_summary"] = {k: v["verdict"] for k, v in res["tests"].items()} | {"first_test": "STOP" if stop else "pass"}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
