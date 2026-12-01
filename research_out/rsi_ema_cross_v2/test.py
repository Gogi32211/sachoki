"""RSI_EMA_CROSS_V2 — the sealed run. usage: backend/.venv/bin/python research_out/rsi_ema_cross_v2/test.py <seal16>"""
import os, sys, json, time, hashlib
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; ALPHA = 0.05 / 6
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21, ERAS, block_bound, day_bound
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last=W["HOLDOUT"][1]); n = bk.n; D = bk.D; tk = bk.tk
M2 = bk.market_excess(); A2 = bk.A2; R2 = bk.R2; c = bk.c
log("frame", n, "eligible", int(bk.ok.sum()))
g = pd.Series(tk)
pos = g.groupby(g).cumcount().to_numpy()
same = lambda k: np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
cs = pd.Series(c, dtype=float)
dlt = cs.diff().where(same(1))
up, dn = dlt.clip(lower=0), (-dlt).clip(lower=0)
def gewm(s, alpha):
    return s.groupby(g).transform(lambda x: x.ewm(alpha=alpha, adjust=False, ignore_na=True).mean()).to_numpy()
au, ad = gewm(up, 1 / 14), gewm(dn, 1 / 14)
with np.errstate(divide="ignore", invalid="ignore"):
    RSI = np.where(ad == 0, 100.0, 100 - 100 / (1 + au / ad))
RSI[pos < 1] = np.nan
rs = pd.Series(RSI)
E14, E34 = gewm(rs, 2 / 35), gewm(rs, 2 / 90)   # names kept: E14 := EMA34(RSI), E34 := EMA89(RSI)
warm = pos >= 200
log("rsi done", float(np.nanmean(RSI)))
def lag(x, k):
    y = np.r_[np.full(k, np.nan), x[:-k]]; y[~same(k)] = np.nan; return y
r1, e14_1, e34_1 = lag(RSI, 1), lag(E14, 1), lag(E34, 1)
dmin = np.fmin.reduce([lag(RSI - E34, k) for k in range(1, 6)])          # min over t-5..t-1 of RSI-E34 (nan only if all nan)
rmin = np.fmin.reduce([lag(RSI, k) for k in range(1, 6)])
ok5 = same(5)
X_UP14 = (RSI > E14) & (r1 <= e14_1)
ARMS = {"H1": X_UP14 & (E34 >= 50) & (dmin < 0) & ok5,
        "H2": (RSI > np.fmax(E14, E34)) & (r1 <= np.fmax(e14_1, e34_1)) & (rmin < 40) & ok5,
        "H3": (RSI < E14) & (r1 >= e14_1) & (r1 >= 70)}
SIDE = {"H1": +1, "H2": +1, "H3": -1}
X50 = (RSI > 50) & (r1 <= 50)
EL = bk.ok & np.isfinite(M2) & warm & np.isfinite(RSI) & np.isfinite(r1)
av = bk.B["avg_vol_20d"].to_numpy(float); dv = c * av
rk = pd.Series(dv).where(EL).groupby(D).rank(ascending=False, method="first").to_numpy(); L500 = EL & (rk <= 500)
idx = np.arange(n); aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band)
rb = np.clip((RSI // 5), 0, 19); rb = np.where(np.isfinite(rb), rb, -1).astype(int)
CELL = rb * 100 + band * 10 + aq
WIN = {w: bk.in_window(idx, *W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}
log("eligible", int(EL.sum()), "liquid500", int(L500.sum()), {h: int((a & EL).sum()) for h, a in ARMS.items()})

def resid(arm, U, col):
    """arm-event residuals (col − same-cell non-arm mean), per window; returns dict window -> (resid, idx)"""
    out = {}
    for w, wm in WIN.items():
        base = U & wm & ~arm; a = np.flatnonzero(U & wm & arm)
        cm = pd.Series(col[base]).groupby(CELL[base]).mean()
        mu = cm.reindex(CELL[a]).to_numpy(); k = np.isfinite(mu) & np.isfinite(col[a])
        out[w] = (col[a][k] - mu[k], a[k])
    return out
res = {"name": SP["name"], "seal": SEAL, "eligible": int(EL.sum()), "liquid500_bars": int(L500.sum()), "first_test": {}, "tests": {}}
for h, arm in ARMS.items():
    s = SIDE[h]; RL = resid(arm, L500, M2)
    mine = float(RL["MINE"][0].mean()); ver = float(RL["VERIFY"][0].mean()); hold = float(RL["HOLDOUT"][0].mean())
    stop = (s * mine) < 0.19; res["first_test"][h] = {"MINE": round(mine, 3), "STOP": bool(stop)}
    x = np.r_[RL["MINE"][0], RL["VERIFY"][0]]; ix = np.r_[RL["MINE"][1], RL["VERIFY"][1]]; d = D[ix]
    dl = float(x.mean()); bb = block_bound(x, d, ALPHA, side=s); dbb = day_bound(x, d, ALPHA, side=s)
    yy = pd.Series(x).groupby(pd.Series(d).str[:4].to_numpy()).mean(); yc = int((s * yy > 0).sum())
    nd, nt = len(np.unique(d)), len(np.unique(tk[ix]))
    core = s * dl >= 0.19 and s * bb > 0 and s * mine > 0 and s * ver > 0 and yc >= 12 and nd >= 200 and nt >= 100
    if stop: v = "STOPPED → NULL"
    elif core and s * hold > 0: v = "SUPPORTED"
    elif core or (s * dl >= 0.095 and s * dbb > 0): v = "WEAK" + (" (HOLDOUT against)" if core else "")
    else: v = "NULL"
    RA = resid(arm, L500, A2); RF = resid(arm, EL, M2)
    a_all = np.r_[RL["MINE"][1], RL["VERIFY"][1]]
    eras = {}
    for nm, lo, hi in ERAS:
        allx = np.r_[x, RL["HOLDOUT"][0]]; alld = np.r_[d, D[RL["HOLDOUT"][1]]]; m = (alld >= lo) & (alld <= hi)
        eras[nm] = round(float(allx[m].mean()), 3) if m.sum() >= 30 else None
    res["tests"][h] = {"side": s, "events_MV": int(len(x)), "events_HOLDOUT": int(len(RL["HOLDOUT"][0])), "days": nd, "tickers": nt,
        "delta_M": round(dl, 3), "MINE": round(mine, 3), "VERIFY": round(ver, 3), "HOLDOUT": round(hold, 3),
        "block_bound": round(bb, 3), "day_bound": round(dbb, 3), "years_claimed": f"{yc}/{len(yy)}",
        "yearly": {k: round(float(v_), 3) for k, v_ in yy.items()},
        "raw_arm_mean": round(float(np.nanmean(R2[a_all])), 3), "raw_arm_median": round(float(np.nanmedian(R2[a_all])), 3),
        "A2_matched": {w: round(float(RA[w][0].mean()), 3) for w in RA},
        "full_universe_M": {w: round(float(RF[w][0].mean()), 3) for w in RF},
        "bands": {bl: round(float(x[band[ix] == bi].mean()), 3) if (band[ix] == bi).sum() >= 30 else None for bi, bl in ((0, "<$21"), (1, "$21-89"), (2, ">=$89"))},
        "eras": eras, "arm_share_of_L500": round(float((arm & L500).sum() / L500.sum()), 4),
        "overlap_with_RSI50_cross": round(float(X50[a_all].mean()), 3), "verdict": v}
    log(h, v, "Δ", round(dl, 3), "M/V/H", round(mine, 3), round(ver, 3), round(hold, 3), "bb", round(bb, 3), "yrs", f"{yc}/{len(yy)}", "n", len(x))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("wrote RESULT.json")
