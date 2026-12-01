"""Z2G_L46_ER_V1 — the sealed run. usage: backend/.venv/bin/python research_out/z2g_l46_er_v1/test.py <seal16>"""
import os, sys, json, time, hashlib
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; ALPHA = 0.05 / 2
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21, ERAS, block_bound, day_bound, day_demean
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last=W["HOLDOUT"][1]); n = bk.n; D = bk.D; tk = bk.tk; o = bk.o; c = bk.c
M2 = bk.market_excess()
same = lambda k: np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
def lead(x, k):
    y = np.r_[x[k:], np.full(k, np.nan)]; y[np.r_[tk[k:] != tk[:-k], np.ones(k, bool)]] = np.nan; return y
def lag(x, k):
    y = np.r_[np.full(k, np.nan), x[:-k]]; y[~same(k)] = np.nan; return y
R = {h: (lead(c, h) / lead(o, 1) - 1) * 100 for h in (5, 10, 20)}
for h in R: R[h][~(lead(o, 1) > 0)] = np.nan
EL = bk.ok & np.isfinite(R[20])
M = {h: day_demean(R[h], D, EL & np.isfinite(R[h])) for h in R}
av = bk.B["avg_vol_20d"].to_numpy(float)
rk = pd.Series(c * av).where(EL).groupby(D).rank(ascending=False, method="first").to_numpy(); L500 = EL & (rk <= 500)
f = pd.read_parquet(f"{H}/data/er.parquet"); ri = bk.rows_of("sym", f.sym.to_numpy(), f.d.to_numpy())
log("features", len(f), "matched to frame", int((ri >= 0).sum()), f"({(ri >= 0).mean()*100:.1f} %)")
ER = np.zeros(n, bool); ZL = np.zeros(n, bool); ER[ri[ri >= 0]] = True; ZL[ri[(ri >= 0) & f.zl.to_numpy()]] = True
ARM = ER & ZL; BASE = ER & ~ZL
idx = np.arange(n); aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band)
r5 = (c / lag(c, 5) - 1); q5 = pd.Series(r5).where(EL & np.isfinite(r5)).groupby(D).rank(pct=True).to_numpy()
q5 = np.where(np.isfinite(q5), np.minimum((q5 * 5).astype(float) // 1, 4), -1).astype(int)
CELLS = {"H1": band * 10 + aq, "H2": (band * 10 + aq) * 10 + q5}
WIN = {w: bk.in_window(idx, *W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}
log("eligible", int(EL.sum()), "L500", int(L500.sum()), "ER∩EL", int((ER & EL).sum()), "arm∩EL", int((ARM & EL).sum()), "arm∩L500", int((ARM & L500).sum()))
def resid(U, col, CELL):
    out = {}
    for w, wm in WIN.items():
        b = U & wm & BASE & np.isfinite(col); a = np.flatnonzero(U & wm & ARM)
        cm = pd.Series(col[b]).groupby(CELL[b]).mean()
        mu = cm.reindex(CELL[a]).to_numpy(); k = np.isfinite(mu) & np.isfinite(col[a])
        out[w] = (col[a][k] - mu[k], a[k])
    return out
def wl(m):
    a = np.flatnonzero(m); out = {"n": int(len(a))}
    for h in (5, 10, 20):
        r = R[h][a]; r = r[np.isfinite(r)]; w, l = r[r > 0], r[r <= 0]
        out[f"h{h}"] = {"win%": round(float((r > 0).mean() * 100), 1), "PF": round(float(w.sum() / -l.sum()), 2), "mean": round(float(r.mean()), 2), "median": round(float(np.median(r)), 2)}
    return out
res = {"name": SP["name"], "seal": SEAL, "match_rate": round(float((ri >= 0).mean()), 4), "first_test": {}, "tests": {}, "raw": {}}
for h, CELL in CELLS.items():
    RL = resid(L500, M[20], CELL)
    mine, ver, hold = (float(RL[w][0].mean()) for w in ("MINE", "VERIFY", "HOLDOUT"))
    stop = mine < 0.19; res["first_test"][h] = {"MINE": round(mine, 3), "STOP": bool(stop)}
    x = np.r_[RL["MINE"][0], RL["VERIFY"][0]]; ix = np.r_[RL["MINE"][1], RL["VERIFY"][1]]; d = D[ix]
    dl = float(x.mean()); bb = block_bound(x, d, ALPHA, side=1); dbb = day_bound(x, d, ALPHA, side=1)
    yy = pd.Series(x).groupby(pd.Series(d).str[:4].to_numpy()).mean(); yc = int((yy > 0).sum())
    ysum = pd.Series(x).groupby(pd.Series(d).str[:4].to_numpy()).sum(); pos = ysum[ysum > 0]; share = float(pos.max() / pos.sum()) if len(pos) else 1.0
    nd, nt = len(np.unique(d)), len(np.unique(tk[ix]))
    core = dl >= 0.19 and bb > 0 and mine > 0 and ver > 0 and yc >= 12 and nd >= 200 and nt >= 100
    if stop: v = "STOPPED → NULL"
    elif core and share <= 0.25: v = "SUPPORTED"
    elif core or (dl >= 0.095 and dbb > 0): v = "WEAK"
    else: v = "NULL"
    RF = resid(EL, M[20], CELL); RB = resid(L500, M2, CELL); R5 = resid(L500, M[5], CELL); R10 = resid(L500, M[10], CELL)
    allx = np.r_[x, RL["HOLDOUT"][0]]; alld = np.r_[d, D[RL["HOLDOUT"][1]]]
    eras = {nm: (round(float(allx[(alld >= lo) & (alld <= hi)].mean()), 3) if ((alld >= lo) & (alld <= hi)).sum() >= 30 else None) for nm, lo, hi in ERAS}
    res["tests"][h] = {"events_MV": int(len(x)), "events_HOLDOUT": int(len(RL["HOLDOUT"][0])), "days": nd, "tickers": nt,
        "delta": round(dl, 3), "MINE": round(mine, 3), "VERIFY": round(ver, 3), "HOLDOUT_descriptive": round(hold, 3),
        "block_bound": round(bb, 3), "day_bound": round(dbb, 3), "years_positive": f"{yc}/{len(yy)}", "max_year_share": round(share, 3),
        "yearly": {k: round(float(v_), 3) for k, v_ in yy.items()},
        "full_universe": {w: round(float(RF[w][0].mean()), 3) for w in RF}, "book_M2": {w: round(float(RB[w][0].mean()), 3) for w in RB},
        "h5": {w: round(float(R5[w][0].mean()), 3) for w in R5}, "h10": {w: round(float(R10[w][0].mean()), 3) for w in R10},
        "bands": {bl: round(float(x[band[ix] == bi].mean()), 3) if (band[ix] == bi).sum() >= 30 else None for bi, bl in ((0, "<$21"), (1, "$21-89"), (2, ">=$89"))},
        "median_resid": round(float(np.median(x)), 3), "eras": eras, "verdict": v}
    log(h, v, "Δ", round(dl, 3), "M/V/H", round(mine, 3), round(ver, 3), round(hold, 3), "bb", round(bb, 3), "dbb", round(dbb, 3), "yrs", f"{yc}/{len(yy)}", "share", round(share, 2), "n", len(x), "days", nd, "tk", nt)
for w in ("MINE", "VERIFY", "HOLDOUT"):
    res["raw"][w] = {"arm": wl(ARM & L500 & WIN[w]), "base": wl(BASE & L500 & WIN[w])}
    log("raw", w, res["raw"][w])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("wrote RESULT.json")
