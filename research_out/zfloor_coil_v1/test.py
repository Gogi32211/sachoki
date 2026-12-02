"""ZFLOOR_COIL_V1 — sealed test. usage (repo root):
    taskpolicy -t 2 -l 2 nice -n 10 backend/.venv/bin/python research_out/zfloor_coil_v1/test.py <seal16> > research_out/zfloor_coil_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/hist_1d_v1"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd
from numba import njit
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v3, day_bound
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2003-06-02", last=WIN["HOLDOUT"][1]); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B; idx = np.arange(n)
o, h, l, c = (x.astype(float) for x in (bk.o, bk.h, bk.l, bk.c)); R2 = bk.R2
sym = Bf.sym.to_numpy().astype(str); tki = pd.factorize(tk)[0].astype(np.int64)
log("frame rows", n)

# ── T/Z codes from the frame (signal_engine formulas; no outcome) ──
def lag(a, k):
    b = np.zeros(n, bool); b[k:] = a[:-k] & (tki[k:] == tki[:-k]); return b
same1 = lag(np.ones(n, bool), 1)
o1 = np.r_[np.nan, o[:-1]]; c1 = np.r_[np.nan, c[:-1]]
isBull = c > o; isBear = c < o
p1Bull = (c1 > o1) & same1; p1Bear = (c1 <= o1) & same1
cTop, cBot, pTop, pBot = np.maximum(o, c), np.minimum(o, c), np.fmax(o1, c1), np.fmin(o1, c1)
with np.errstate(invalid="ignore", divide="ignore"):
    engOk = (np.abs(c - o) / np.maximum(np.abs(c1 - o1), 1e-10) >= 1.0) & (cTop >= pTop) & (pBot >= cBot)
insOk = (cTop <= pTop) & (cBot >= pBot)
Z6 = p1Bear & isBear & engOk
Z10 = p1Bear & isBear & insOk & ~engOk
Z11 = p1Bear & isBear & (o > o1) & ((c > c1) | (c > o1)) & ~engOk
T9 = p1Bear & isBull & insOk & ~engOk
T10 = p1Bull & isBull & insOk & ~engOk
Z9 = p1Bull & isBear & insOk & ~engOk
CODES = {"Z6": Z6, "Z10": Z10, "Z11": Z11, "T9": T9, "T10": T10, "Z9": Z9}

# ── data contract: agreement with the app's zone_pcross tz (2015, 2024) — abort before outcomes on failure ──
Zp = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz"])
Zp["d"] = Zp.d.astype(str).str[:10]; Zp = Zp[Zp.d.str[:4].isin(["2015", "2024"])]; Zp["sym"] = Zp.sym.astype(str).str.split("~").str[0]
Zp = Zp.drop_duplicates(["sym", "d"])
r = bk.rows_of("sym", Zp.sym.to_numpy(), Zp.d.to_numpy()); hasc = Zp.tz.notna().to_numpy(); okr = (r >= 0) & hasc; tzv = Zp.tz.astype(str).to_numpy()[okr]; rr = r[okr]
# contract note (fixed before any outcome): the zone store leaves ~31 % of bars uncoded (tz NaN); only rows where the app HAS a code are compared
CON = {"joined_rows": int((r >= 0).sum()), "join_rate": round(float((r >= 0).mean()), 4), "compared_rows_app_coded": int(okr.sum())}
fail = []
for k, m in CODES.items():
    mine = m[rr]; app = tzv == k; both = mine | app
    agree = float((mine == app)[both].mean()) if both.any() else 1.0
    CON[k] = {"frame": int(mine.sum()), "app": int(app.sum()), "agree_on_union": round(agree, 4)}
    if agree < 0.95: fail.append(k)
log("contract", CON)
if fail:
    json.dump({"seal": SEAL, "contract": CON, "ABORT": f"code agreement < 95 % for {fail}"}, open(f"{H}/RESULT.json", "w"), indent=1)
    log("ABORT — contract failed for", fail); sys.exit(1)
del Zp

# ── arms and controls ──
Q = Z10 | Z11; IN = Z10 | T9 | T10 | Z9
E = {"H1": Q & (lag(Q, 1) | lag(Q, 2)), "H2": Q & lag(Z6, 1) & lag(Q, 2), "H3": IN & lag(IN, 1), "H4": T9 & lag(Z10, 1)}
C12 = Q & ~lag(Q, 1) & ~lag(Q, 2); C34 = IN & ~lag(IN, 1)
CTRL = {"H1": C12, "H2": C12, "H3": C34, "H4": C34}
ix = np.flatnonzero(E["H1"] & (sym == "RGTI") & (D >= "2024-06-01")); log("RGTI H1 sanity (expect 2024-11-20, 2025-09-08, 2025-12-02):", D[ix].tolist())
ix = np.flatnonzero(E["H2"] & (sym == "RGTI") & (D >= "2024-06-01")); log("RGTI H2 sanity (expect 2025-09-08):", D[ix].tolist())

# ── outcomes ──
ent = o[np.minimum(idx + 1, n - 1)]
H20 = np.full(n, np.nan); mx = np.full(n, -np.inf); mn = np.full(n, np.inf); g20 = idx + 20 < bk.ends_of
for k in range(1, 21):
    j = np.minimum(idx + k, n - 1); mx = np.maximum(mx, c[j]); mn = np.minimum(mn, c[j])
H20[g20] = (c[idx[g20] + 20] / ent[g20] - 1) * 100
fin = g20 & bk.ok & np.isfinite(H20) & (ent > 0)
H20[~fin] = np.nan
BIGUP = fin & (mx >= 1.2 * ent); BIGDN = fin & (mn <= 0.8 * ent); del mx, mn
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
ALL = bk.ok.copy()
AQ = np.full(n, -1); el = np.flatnonzero(bk.ok); AQ[el] = bk.aq(el); BAND = bk.band; YR = D.astype("U4")
log("L500 rows", int(L500.sum()), "| with h20", int((L500 & fin).sum()))

def demean(x, base):
    m = base & np.isfinite(x); s = pd.Series(x[m]).groupby(D[m]).mean(); return x - pd.Series(D).map(s).to_numpy(float)
def matched(x, base):
    m = base & np.isfinite(x); key = pd.MultiIndex.from_arrays([D[m], BAND[m], AQ[m]])
    s = pd.Series(x[m], index=key).groupby(level=[0, 1, 2]).mean()
    out = np.full(n, np.nan); k2 = pd.MultiIndex.from_arrays([D[base], BAND[base], AQ[base]]); out[base] = x[base] - s.reindex(k2).to_numpy(); return out
UNI = {"L500": L500, "ALL": ALL}
A20 = {u: matched(H20, m) for u, m in UNI.items()}
M2B = {u: demean(R2, m) for u, m in UNI.items()}
def wmask(w, base):
    m = np.zeros(n, bool); i = np.flatnonzero(base); m[i] = bk.in_window(i, *WIN[w]); return m

def diff_block_bound(xa, da, xc, dc, alpha, mb=20, nb=3000, seed=20261124):
    days = np.unique(np.r_[da, dc]); ia = np.searchsorted(days, da); ic = np.searchsorted(days, dc); nd = len(days)
    sa = np.bincount(ia, xa, nd); na = np.bincount(ia, None, nd); sc = np.bincount(ic, xc, nd); nc = np.bincount(ic, None, nd)
    rng = np.random.default_rng(seed); out = np.empty(nb)
    for b in range(nb):
        sel = np.empty(nd, np.int64); i = 0
        while i < nd:
            st = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); sel[i:i + k] = (st + np.arange(k)) % nd; i += k
        out[b] = sa[sel].sum() / max(na[sel].sum(), 1) - sc[sel].sum() / max(nc[sel].sum(), 1)
    return float(np.percentile(out, 100 * alpha))

def lift(arm_rows, ctl_rows, flag):
    cell = lambda r: pd.MultiIndex.from_arrays([YR[r], BAND[r], AQ[r]])
    rate = pd.Series(flag[ctl_rows].astype(float), index=cell(ctl_rows)).groupby(level=[0, 1, 2]).mean()
    e = rate.reindex(cell(arm_rows)).to_numpy(); k = np.isfinite(e)
    return (round(float(flag[arm_rows][k].sum() / e[k].sum()), 3) if e[k].sum() > 0 else None), round(float(flag[arm_rows].mean() * 100), 2), round(float(flag[ctl_rows].mean() * 100), 2)

MC = {}
def getM(hn, u):
    if (hn, u) not in MC: MC[(hn, u)] = demean(H20, UNI[u] & fin & ~E[hn])
    return MC[(hn, u)]
def block(hn, arm, ctl, u, wm):
    a = np.flatnonzero(arm & UNI[u] & wm & fin); cc = np.flatnonzero(ctl & UNI[u] & wm & fin)
    if len(a) < 20: return {"n": int(len(a))}
    x = getM(hn, u)[a]; Ax = A20[u]
    pb = np.where(c[a] < 21, "<21", np.where(c[a] < 89, "21-89", ">=89"))
    lu = lift(a, cc, BIGUP); ld = lift(a, cc, BIGDN)
    return {"n": int(len(a)), "days": int(len(np.unique(D[a]))), "tickers": int(len(np.unique(tk[a]))),
            "M20": round(float(np.nanmean(x)), 3), "M20_median": round(float(np.nanmedian(x)), 3),
            "raw_h20": round(float(np.nanmean(H20[a])), 3), "raw_h20_median": round(float(np.nanmedian(H20[a])), 3), "up": round(float((H20[a] > 0).mean() * 100), 1),
            "A20": round(float(np.nanmean(Ax[a])), 3), "ctrl_n": int(len(cc)), "ctrl_A20": round(float(np.nanmean(Ax[cc])), 3) if len(cc) else None,
            "D_ctrl": round(float(np.nanmean(Ax[a]) - np.nanmean(Ax[cc])), 3) if len(cc) else None,
            "bigup_lift": lu[0], "bigup_rate": lu[1], "bigup_rate_ctrl": lu[2], "bigdn_lift": ld[0], "bigdn_rate": ld[1], "bigdn_rate_ctrl": ld[2],
            "Book60_M2": round(float(np.nanmean(M2B[u][a])), 3), "Book60_raw": round(float(np.nanmean(R2[a])), 3),
            "bands": {k: [round(float(np.nanmean(x[pb == k])), 3), int((pb == k).sum())] for k in ("<21", "21-89", ">=89") if (pb == k).sum() >= 10}}

res = {"seal": SEAL, "contract": CON, "counts": {k: {"all_rows": int(v.sum()), "L500": int((v & L500).sum())} for k, v in E.items()} |
       {"C12_L500": int((C12 & L500).sum()), "C34_L500": int((C34 & L500).sum())}, "tests": {}}
log("counts", res["counts"])
WM = {u: {w: wmask(w, UNI[u]) for w in WIN} for u in UNI}
for hn in ("H1", "H2", "H3", "H4"):
    arm, ctl = E[hn], CTRL[hn]; out = {}
    for u in UNI:
        out[u] = {w: block(hn, arm, ctl, u, WM[u][w]) for w in WIN}
    mine = out["L500"]["MINE"]
    stop = not ((mine.get("D_ctrl") is not None and mine["D_ctrl"] >= FT["D_ctrl"]) or (mine.get("bigup_lift") is not None and mine["bigup_lift"] >= FT["lift_up"]))
    hist = WM["L500"]["MINE"] | WM["L500"]["VERIFY"]
    rows = np.flatnonzero(arm & L500 & hist & fin); M = getM(hn, "L500")
    v = verdict_v3(H20[rows], M[rows], D[rows], tk[rows], ALPHA, side=1, a2=A20["L500"][rows])
    rows_all = np.flatnonzero(arm & L500 & (hist | WM["L500"]["HOLDOUT"]) & fin)
    v_all = verdict_v3(H20[rows_all], M[rows_all], D[rows_all], tk[rows_all], ALPHA, side=1)
    cr = np.flatnonzero(CTRL[hn] & L500 & hist & fin)
    dd = round(float(np.nanmean(A20["L500"][rows]) - np.nanmean(A20["L500"][cr])), 3)
    ddb = round(diff_block_bound(A20["L500"][rows], D[rows], A20["L500"][cr], D[cr], ALPHA), 3)
    ver = out["L500"]["VERIFY"].get("M20")
    final = "STOP (first test)" if stop else (v["verdict"] if (ver is not None and ver > 0) or v["verdict"].startswith("NULL") else "NULL (VERIFY on the wrong side)")
    if not stop: final += " · " + ("adds over control" if dd >= 0.19 and ddb > 0 else "≈ control")
    yt = pd.DataFrame({"y": D[rows_all].astype("U4"), "x": M[rows_all]}).groupby("y").x.agg(["mean", "size"]).round(3)
    out.update({"first_test_STOP": bool(stop), "pooled": v, "eras_2004_26": v_all.get("eras"), "D_ctrl_pooled": dd, "D_ctrl_block_bound": ddb,
                "years": {y: [float(r_["mean"]), int(r_["size"])] for y, r_ in yt.iterrows()}, "VERDICT": final})
    res["tests"][hn] = out
    log(hn, "| MINE D_ctrl", mine.get("D_ctrl"), "lift_up", mine.get("bigup_lift"), "| pooled M20", v.get("mkt_mean"), "med", v.get("mkt_median"),
        "bb", v.get("block_bound"), "db", v.get("day_bound"), "yrs", v.get("years_sign"), "| D_ctrl", dd, "bb", ddb, "→", final)
    for u in UNI:
        for w in WIN:
            b = out[u][w]; log("   ", u, w, {k: b.get(k) for k in ("n", "days", "tickers", "M20", "M20_median", "raw_h20", "raw_h20_median", "up", "A20", "ctrl_A20", "D_ctrl", "bigup_lift", "bigup_rate", "bigup_rate_ctrl", "bigdn_lift", "Book60_M2")})
    log("    eras", [(e["era"], e.get("n"), e.get("mkt"), e.get("raw_median"), e.get("state")) for e in v_all.get("eras", [])])

# ── descriptive context (L500, 2004-21 pooled and HOLDOUT; M20) ──
@njit(cache=False)
def ctx(ev, c, h, l, tk):
    out = np.full((len(ev), 4), np.nan)
    for k in range(len(ev)):
        i = ev[k]
        if i < 60 or tk[i - 60] != tk[i]: continue
        out[k, 0] = (c[i] / c[i - 20] - 1) * 100
        lo = c[i - 60:i + 1].min(); hi = c[i - 60:i + 1].max(); out[k, 1] = (c[i] - lo) / (hi - lo) * 100 if hi > lo else np.nan
        h25 = h[i - 25:i].max(); l25 = l[i - 25:i].min(); out[k, 2] = 1.0 if (h25 / l25 - 1 <= 0.35 and c[i] <= 1.06 * l25) else 0.0
        out[k, 3] = 1.0 if l[i] >= l[i - 2] else 0.0
    return out
CF = np.zeros(n, bool)
F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"); F = F[(F.setup == "🧊Coil-Floor") & (F.d.astype(str) <= "2021-09-30")].drop_duplicates(["ticker", "d"])
r = bk.rows_of("series", F.ticker.to_numpy(), F.d.astype(str).to_numpy()); CF[r[r >= 0]] = True
Pf = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet"); Pf = Pf[Pf.codes.astype(str).str.contains("🧊CF") & (Pf.d.astype(str) >= "2021-10-01")].drop_duplicates(["ticker", "d"])
r = bk.rows_of("sym", Pf.ticker.to_numpy(), Pf.d.astype(str).to_numpy()); CF[r[r >= 0]] = True
CF5 = CF.copy()
for k in range(1, 6): CF5 |= lag(CF, k)
sp = np.flatnonzero(sym == "SPY"); spy = pd.Series(c[sp], index=D[sp]); spy = spy[~spy.index.duplicated()].sort_index()
up_reg = (spy > spy.ewm(span=200, adjust=False).mean()).reindex(D).fillna(False).to_numpy()
DS = {}
for hn in ("H1", "H2", "H3", "H4"):
    arm = E[hn]; M = getM(hn, "L500"); DS[hn] = {}
    for per, wm in (("2004-21", WM["L500"]["MINE"] | WM["L500"]["VERIFY"]), ("2022-26", WM["L500"]["HOLDOUT"])):
        a = np.flatnonzero(arm & L500 & wm & fin); X = ctx(a.astype(np.int64), c, h, l, tki)
        sl = {"pre20 < -5": X[:, 0] < -5, "pre20 -5..+5": (X[:, 0] >= -5) & (X[:, 0] <= 5), "pre20 > +5": X[:, 0] > 5,
              "pos60 low third": X[:, 1] < 33.3, "pos60 mid": (X[:, 1] >= 33.3) & (X[:, 1] < 66.7), "pos60 top third": X[:, 1] >= 66.7,
              "floor held (low >= low t-2)": X[:, 3] == 1, "floor broken": X[:, 3] == 0, "in a coil base": X[:, 2] == 1, "no coil": X[:, 2] == 0,
              "Coil-Floor fire t-5..t": CF5[a], "no Coil-Floor": ~CF5[a], "SPY up": up_reg[a], "SPY down": ~up_reg[a]}
        DS[hn][per] = {k: {"n": int(m.sum()), "share": round(float(m.mean() * 100), 1), "M20": round(float(np.nanmean(M[a][m])), 3) if m.sum() >= 20 else None,
                           "median_h20": round(float(np.nanmedian(H20[a][m])), 3) if m.sum() >= 20 else None,
                           "bigup": round(float(BIGUP[a][m].mean() * 100), 2) if m.sum() >= 20 else None} for k, m in sl.items()}
        log(hn, per, {k: (v_["n"], v_["M20"], v_["median_h20"]) for k, v_ in DS[hn][per].items()})
res["descriptive"] = DS
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("end")
