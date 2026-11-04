"""RS_ROWS_V1 — the sealed test (spec.json / SPEC.md). Needs build.py outputs (no outcomes).
usage: backend/.venv/bin/python research_out/rs_rows_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
from scipy import sparse
from scipy.stats import norm
import logging; logging.disable(logging.WARNING)
from book2 import Book21                                                          # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
rng = np.random.default_rng(20261124)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 2; NPL = 100
MK = json.load(open(f"{H}/data/marks.json")); MARKS, FAM = MK["marks"], MK["family"]; NM = len(MARKS)
bk = Book21(first="2004-01-02", last="2026-10-28"); EL = bk.ok & np.isfinite(bk.A2)
RS = pd.read_parquet(f"{H}/data/rs.parquet").set_index(["ticker", "d"])

# accumulators: per window, per mark, per date → sums / counts for rs / non-rs (observed and placebo)
ACC = {w: [] for w in ("MINE", "VERIFY")}
PLS = {w: np.zeros((NPL, NM)) for w in ("MINE", "VERIFY")}; PLN = {w: np.zeros((NPL, NM)) for w in ("MINE", "VERIFY")}


def group_stats(X, a, dates, rs):
    """per (date, rs) group: sum of A2 and count over rows carrying each mark → (dates_u, S_rs, C_rs, S_no, C_no) [dates × marks]."""
    du, di = np.unique(dates, return_inverse=True)
    out = []
    for flag in (True, False):
        m = rs == flag
        G = sparse.csr_matrix((np.ones(int(m.sum())), (di[m], np.flatnonzero(m))), shape=(len(du), len(a)))
        Gw = sparse.csr_matrix((a[m], (di[m], np.flatnonzero(m))), shape=(len(du), len(a)))
        out += [np.asarray((Gw @ X).todense()), np.asarray((G @ X).todense())]
    return du, out[0], out[1], out[2], out[3]


for y in range(2021, 2027):
    X = sparse.load_npz(f"{H}/data/X_{y}.npz").tocsr(); K = pd.read_parquet(f"{H}/data/keys_{y}.parquet")
    rsj = RS.reindex(pd.MultiIndex.from_arrays([K.ticker, K.d]))
    known = rsj.rs_known.fillna(False).to_numpy(bool); rsf = rsj.rs.fillna(False).to_numpy(bool)
    r = bk.rows_of("sym", K.ticker.to_numpy(), K.d.to_numpy())
    ok = (r >= 0) & known
    ok[ok] = EL[r[ok]]
    for w in ("MINE", "VERIFY"):
        inw = ok.copy(); inw[inw] = bk.in_window(r[inw], *WIN[w])
        if not inw.any():
            continue
        ix = np.flatnonzero(inw); Xw = X[ix]; a = bk.A2[r[ix]]; dts = K.d.to_numpy()[ix]; f = rsf[ix]
        ACC[w].append(group_stats(Xw, a, dts, f))
        du, di = np.unique(dts, return_inverse=True); srt = np.argsort(di, kind="stable")
        for p in range(NPL):
            g = np.empty_like(f); g[srt] = f[np.lexsort((rng.random(len(f)), di))]   # RS shuffled within each date
            _, Sr, Cr, Sn, Cn = group_stats(Xw, a, dts, g)
            with np.errstate(invalid="ignore", divide="ignore"):
                d = Sr / Cr - Sn / Cn
            fin = (Cr > 0) & (Cn > 0)
            PLS[w][p] += np.where(fin, d, 0).sum(0); PLN[w][p] += fin.sum(0)
    log(y, "rows", len(K), "eligible", int(ok.sum()))


def mark_diffs(parts):
    """→ dict mark index → (dates, diffs)."""
    D_, Dd = [], []
    for du, Sr, Cr, Sn, Cn in parts:
        with np.errstate(invalid="ignore", divide="ignore"):
            d = Sr / Cr - Sn / Cn
        d[(Cr == 0) | (Cn == 0)] = np.nan
        D_.append(d); Dd.append(du)
    return np.vstack(D_), np.concatenate(Dd)


def summarise(parts):
    Dm, dd = mark_diffs(parts)
    n = np.isfinite(Dm).sum(0); mean = np.nanmean(np.where(np.isfinite(Dm), Dm, np.nan), 0)
    elig = n >= 200
    return Dm, dd, n, mean, elig


RES = {}
OBS = {}
for w in ("MINE", "VERIFY"):
    Dm, dd, n, mean, elig = summarise(ACC[w]); OBS[w] = (Dm, dd, n, mean, elig)
    pooled = float(np.nanmean(mean[elig])); share = float(np.mean(mean[elig] > 0))
    pp, ps = [], []
    for p in range(NPL):
        m2 = PLS[w][p] / np.maximum(PLN[w][p], 1); e2 = elig & (PLN[w][p] > 0)
        pp.append(np.nanmean(m2[e2])); ps.append(np.mean(m2[e2] > 0))
    RES[w] = {"eligible_marks": int(elig.sum()), "pooled": round(pooled, 3), "share_pos": round(share, 3),
              "placebo_p_pooled": round(float(np.mean(np.array(pp) >= pooled)), 3), "placebo_pooled_p50_p97_5": [round(float(np.median(pp)), 3), round(float(np.percentile(pp, 97.5)), 3)],
              "placebo_share_p97_5": round(float(np.percentile(ps, 97.5)), 3)}
    log(w, RES[w])
m_, v_ = RES["MINE"], RES["VERIFY"]
stop = m_["pooled"] < 0.25 or m_["share_pos"] < 0.60
h1 = all(RES[w]["pooled"] >= 0.5 and RES[w]["placebo_p_pooled"] < ALPHA for w in RES)
h2 = all(RES[w]["share_pos"] >= 0.70 and RES[w]["share_pos"] > RES[w]["placebo_share_p97_5"] for w in RES)
OUT = {"seal": SEAL, "windows": RES,
       "H1_POOLED": "STOP" if stop else ("FORWARD_CANDIDATE" if h1 else "NULL"),
       "H2_BREADTH": "STOP" if stop else ("FORWARD_CANDIDATE" if h2 else "NULL")}

# ---- per-mark table (both windows pooled, day-cluster t, BH q)
DmA = np.vstack([OBS["MINE"][0], OBS["VERIFY"][0]]); ddA = np.concatenate([OBS["MINE"][1], OBS["VERIFY"][1]])
rows = []
for j in range(NM):
    v = DmA[:, j]; f = np.isfinite(v)
    if f.sum() < 200:
        continue
    x = v[f]; t = x.mean() / (x.std(ddof=1) / np.sqrt(len(x)))
    mM = OBS["MINE"][3][j] if OBS["MINE"][2][j] >= 50 else np.nan; mV = OBS["VERIFY"][3][j] if OBS["VERIFY"][2][j] >= 50 else np.nan
    rows.append({"mark": MARKS[j], "family": FAM[j], "dates": int(f.sum()), "mean": round(float(x.mean()), 3), "MINE": round(float(mM), 3) if np.isfinite(mM) else None,
                 "VERIFY": round(float(mV), 3) if np.isfinite(mV) else None, "p": float(2 * norm.sf(abs(t)))})
T = pd.DataFrame(rows).sort_values("p")
m = len(T); T["q"] = (T.p * m / np.arange(1, m + 1))[::-1].cummin()[::-1].clip(upper=1)
T = T.sort_values("mean")
helps = T[(T.q < 0.05) & (T.MINE > 0) & (T.VERIFY > 0)]; hurts = T[(T.q < 0.05) & (T.MINE < 0) & (T.VERIFY < 0)]
OUT["per_mark_counts"] = {"tested": int(m), "helps_q05_both": int(len(helps)), "hurts_q05_both": int(len(hurts))}
OUT["helps_by_family"] = helps.family.value_counts().to_dict(); OUT["hurts_by_family"] = hurts.family.value_counts().to_dict()
OUT["family_mean"] = T.groupby("family")["mean"].agg(["count", "mean"]).round(3).sort_values("mean").to_dict("index")
T.to_csv(f"{H}/per_mark.csv", index=False)
# ---- by year: pooled mark mean per calendar year
yrs = {}
for yy in sorted(set(d[:4] for d in ddA)):
    sel = np.array([d[:4] == yy for d in ddA]); Dy = DmA[sel]
    ny = np.isfinite(Dy).sum(0); my = np.nanmean(np.where(np.isfinite(Dy), Dy, np.nan), 0)
    yrs[yy] = round(float(np.nanmean(my[ny >= 50])), 3) if (ny >= 50).any() else None
OUT["by_year"] = yrs
log("verdicts", OUT["H1_POOLED"], OUT["H2_BREADTH"], OUT["per_mark_counts"], "by year", yrs)
log("hurts by family", OUT["hurts_by_family"]); log("helps by family", OUT["helps_by_family"])
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("done")
