"""CONF20_V1 POST-HOC DIAGNOSTIC (after the sealed result; not a test): placebo models' decile deltas + a volatility-only baseline. Copied from the sealed run (SPEC.md, c56b838). Pass 1 features → disk; pass 2 TRAIN selection (Gram-based L1 + OLS);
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



mean = lambda m: float(np.nanmean(A2[m]))
out = {"note": "post-hoc diagnostic after RESULT.json; placebo models trained on within-date-permuted TRAIN targets"}
def deciles(S, lab):
    MM = np.isfinite(S) & ELIG; trs = S[MM & (ERA == 0)]; p10, p90 = np.percentile(trs, [10, 90])
    r = {}
    for k, e in enumerate(ERAS):
        A = MM & (ERA == k)
        r[e] = {"top": round(mean(A & (S >= p90)) - mean(A), 3), "bottom": round(mean(A & (S <= p10)) - mean(A), 3),
                "top_share": round(float((S[A] >= p90).mean()), 3), "bottom_share": round(float((S[A] <= p10).mean()), 3)}
    out[lab] = r; log(lab, r)
deciles(SC, "MODEL")
for i, P in enumerate(PS): deciles(P, f"PLACEBO{i}")
# volatility-only baseline: -ATR% (lower ATR inside the matched ATR quintile)
deciles(-bk.atrp.astype(float), "BASELINE_minus_ATRpct")
# RSI-only baseline: -RSI
deciles(-bk.rsi.astype(float), "BASELINE_minus_RSI")
out["placebo_features"] = [[FEATS[s_] for s_ in ps] for ps, _ in placebos]
out["placebo_betas"] = [[round(float(b), 3) for b in pb] for _, pb in placebos]
json.dump(out, open(f"{H}/DIAG.json", "w"), indent=1, default=str); log("written DIAG.json")
