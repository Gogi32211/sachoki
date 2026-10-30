"""T12_RETEST_V1 — the sealed run (SPEC.md, 8221cf9). One run; HOLDOUT descriptive."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book2, verdict_v2                                              # noqa: E402
F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
MINE, VER, HOLD = ("2004-01-02", "2012-12-31"), ("2013-01-02", "2021-12-31"), ("2022-01-03", "2026-10-28")
ALPHA = 0.05 / 7
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book2(first="2004-01-02", last="2026-10-28", hist=F26)
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2; o, h, l, c = bk.o, bk.h, bk.l, bk.c; rsi = bk.rsi
log("frame", n, "eligible", int(bk.ok.sum()))
con = duckdb.connect(); con.execute("SET memory_limit='7GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, l_sig ls, bar_line5 l5, open o, high hi, low lo, close cl"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2003-09-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) WHERE code IS NOT NULL""").fetchdf()
con.close()
TKU, TKC = np.unique(tk, return_inverse=True); DAYS = np.unique(D); DC = np.searchsorted(DAYS, D)
KEYS = TKC.astype(np.int64) * 10000 + DC; ORD = np.argsort(KEYS, kind="stable"); SK = KEYS[ORD]
xt = np.searchsorted(TKU, X.ticker.to_numpy()); xt_ok = xt < len(TKU); xt_ok[xt_ok] &= TKU[xt[xt_ok]] == X.ticker.to_numpy()[xt_ok]
xd = X.d.to_numpy().astype(str); xdc = np.searchsorted(DAYS, xd); xd_ok = xdc < len(DAYS); xd_ok[xd_ok] &= DAYS[xdc[xd_ok]] == xd[xd_ok]
q = xt.astype(np.int64) * 10000 + xdc; pos = np.minimum(np.searchsorted(SK, q), len(SK) - 1); hit = xt_ok & xd_ok & (SK[pos] == q)
fi = ORD[pos[hit]]
sh = (np.abs(X.cl.to_numpy()[hit] / X.o.to_numpy()[hit] - c[fi] / o[fi]) < 1e-3) & (np.abs(X.hi.to_numpy()[hit] / X.lo.to_numpy()[hit] - h[fi] / l[fi]) < 1e-3)
CODE = np.full(n, "", dtype=object); LS = CODE.copy(); L5 = CODE.copy()
CODE[fi[sh]] = X.code.to_numpy()[hit][sh]; LS[fi[sh]] = X.ls.fillna("").to_numpy()[hit][sh]; L5[fi[sh]] = X.l5.fillna("").to_numpy()[hit][sh]
CODE = CODE.astype("U4"); LS = LS.astype("U6"); L5 = L5.astype("U12")
log("codes joined", int((CODE != "").sum()), "shape ok", round(float(sh.mean()), 4)); del X, q, pos, KEYS, SK, ORD

TID = TKC
def nxt(k):
    m = np.zeros(n, bool); m[:-k] = TID[:-k] == TID[k:]; return m
def sh_(a, k, fill=""):
    out = np.full(n, fill, dtype=a.dtype); out[:-k] = a[k:]; return out      # a[i+k]
ok = bk.ok & np.isfinite(A2)
r30 = (rsi >= 30) & (rsi <= 45)
anc = np.isin(CODE, ["Z11", "Z3", "Z1G", "Z5"]) & r30
fam_anchor = anc & nxt(2) & np.isin(sh_(CODE, 1), ["T3", "T5"]) & np.isin(sh_(CODE, 2), ["T11", "T12"])
R1 = np.zeros(n, bool); R1[np.flatnonzero(fam_anchor) + 2] = True; R1 &= ok
R2 = R1 & (LS == "L5")
psr = np.char.find(L5, "PS") >= 0; r2l = np.char.find(L5, "R2L") >= 0
R3 = ok & (CODE == "T12") & (LS == "L46") & psr & r2l & r30
R4 = ok & (CODE == "T11") & (LS == "L46") & psr & r2l & r30
S1 = ok & (CODE == "T12"); T5 = ok & (CODE == "T5")
ends = bk.ends_of


def zone_bo(anchors):
    sig = []; down = 0
    for j in anchors:
        hi_, lo_ = h[j], l[j]; e = min(j + 21, ends[j]); got = False
        for qq in range(j + 1, e):
            if c[qq] > hi_: sig.append(qq); got = True; break
            if c[qq] < lo_: down += 1; got = True; break
    m = np.zeros(n, bool); m[np.array(sig, np.int64)] = True
    return m & ok, down


zanc = np.flatnonzero((CODE == "T12") & (LS == "L46")); R5, zdown = zone_bo(zanc)
canc = np.flatnonzero((CODE != "") & ~((CODE == "T12") & (LS == "L46")) & bk.ok & (np.arange(n) % 20 == 0)); R5c, cdown = zone_bo(canc)
log("R5 anchors", len(zanc), "events", int(R5.sum()), "broken down first", zdown, "| control anchors", len(canc), "events", int(R5c.sum()))

idx = np.arange(n)
W = {w: bk.in_window(idx, *rng) for w, rng in (("MINE", MINE), ("VERIFY", VER), ("HOLDOUT", HOLD))}
MV = W["MINE"] | W["VERIFY"]; Y = D.astype("U4")


def contrast(xa, da, xb, db_, nb=5000, mb=20, seed=20261124, block=True):
    days = np.unique(np.r_[da, db_]); ia, ib = np.searchsorted(days, da), np.searchsorted(days, db_)
    sa, wa = np.bincount(ia, xa, len(days)), np.bincount(ia, None, len(days)).astype(float)
    sb, wb = np.bincount(ib, xb, len(days)), np.bincount(ib, None, len(days)).astype(float)
    rng = np.random.default_rng(seed); N = len(days); out = np.empty(nb)
    for b in range(nb):
        if block:
            ix = np.empty(N, np.int64); i = 0
            while i < N:
                s0 = rng.integers(N); L = rng.geometric(1 / mb); kk = min(L, N - i); ix[i:i + kk] = (s0 + np.arange(kk)) % N; i += kk
        else:
            ix = rng.integers(0, N, N)
        out[b] = sa[ix].sum() / max(wa[ix].sum(), 1e-9) - sb[ix].sum() / max(wb[ix].sum(), 1e-9)
    return float(np.percentile(out, 100 * ALPHA))


SINGLE = {"R1_family": R1, "R2_family_L5": R2, "R3_T12L46_PS_R2L": R3, "R4_T11L46_PS_R2L": R4, "S1_T12": S1}
PAIR = {"R5_T12L46_zoneBO_vs_ctrl": (R5, R5c), "S2_T12_vs_T5": (S1, T5)}
mean = lambda m: float(np.nanmean(A2[m])) if m.any() else float("nan")
ft = {k: round(mean(m & W["MINE"]), 3) for k, m in SINGLE.items()}
ft.update({k: round(mean(a & W["MINE"]) - mean(b & W["MINE"]), 3) for k, (a, b) in PAIR.items()})
stop = all(not (v >= 0.5) for v in ft.values())
res = {"spec": "SPEC.md (8221cf9)", "first_test": {"MINE": ft, "STOP": bool(stop)},
       "n_by_window": {k: {w: int((m & W[w]).sum()) for w in W} for k, m in {**SINGLE, "R5_events": R5, "R5_control": R5c, "T5": T5}.items()},
       "R5_anchor_counts": {"T12L46_anchors": int(len(zanc)), "broken_down_first": int(zdown), "control_anchors": int(len(canc)), "control_down_first": int(cdown)}, "tests": {}}
log("first test", res["first_test"])
for k, m in SINGLE.items():
    mv = m & MV
    r = verdict_v2(A2[mv], D[mv], tk[mv], ALPHA, mine_sign=np.sign(ft[k]) if np.isfinite(ft[k]) else None, side=+1)
    r["MINE"] = ft[k]; r["VERIFY"] = round(mean(m & W["VERIFY"]), 3); r["HOLDOUT"] = round(mean(m & W["HOLDOUT"]), 3)
    r["median"] = round(float(np.nanmedian(A2[mv])), 3) if mv.any() else None
    r["yearly"] = {kk: round(float(v), 2) for kk, v in pd.Series(A2[mv]).groupby(Y[mv]).mean().items()}
    if stop or not (r["MINE"] > 0 and r["VERIFY"] > 0):
        r["verdict"] = "NULL" if stop else ("WEAK" if r["verdict"] in ("SUPPORTED", "WEAK") else "NULL")
    res["tests"][k] = r; log(k, r["verdict"], "n", r["n"], "mean", r["mean"], "M/V/H", r["MINE"], r["VERIFY"], r["HOLDOUT"], "bound", r["block_bound"], "yrs", r["years_sign"])
for k, (a, b) in PAIR.items():
    A_, B_ = a & MV, b & MV
    dl = mean(A_) - mean(B_)
    yy = (pd.Series(A2[A_]).groupby(Y[A_]).mean() - pd.Series(A2[B_]).groupby(Y[B_]).mean()).dropna()
    pos_ = yy.clip(lower=0); share = float(pos_.max() / max(pos_.sum(), 1e-9))
    mine = ft[k]; ver = mean(a & W["VERIFY"]) - mean(b & W["VERIFY"])
    bound = contrast(A2[A_], D[A_], A2[B_], D[B_]); dbound = contrast(A2[A_], D[A_], A2[B_], D[B_], block=False)
    nd = (len(np.unique(D[A_])), len(np.unique(D[B_]))); nt = (len(np.unique(tk[A_])), len(np.unique(tk[B_])))
    okv = (not stop) and dl >= 0.5 and bound > 0 and mine > 0 and ver > 0 and int((yy > 0).sum()) >= 12 and share <= 0.25 and min(nd) >= 200 and min(nt) >= 100
    r = {"n": [int(A_.sum()), int(B_.sum())], "delta": round(dl, 3), "arm_means": [round(mean(A_), 3), round(mean(B_), 3)], "MINE": mine, "VERIFY": round(ver, 3),
         "HOLDOUT": round(mean(a & W["HOLDOUT"]) - mean(b & W["HOLDOUT"]), 3), "block_bound": round(bound, 3), "day_bound": round(dbound, 3),
         "years_pos": f"{int((yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3), "days": nd, "tickers": nt, "yearly": {kk: round(float(v), 2) for kk, v in yy.items()},
         "verdict": "SUPPORTED" if okv else ("WEAK" if (not stop and dl >= 0.3 and dbound > 0) else "NULL")}
    res["tests"][k] = r; log(k, r["verdict"], "Δ", r["delta"], r["arm_means"], "M/V/H", r["MINE"], r["VERIFY"], r["HOLDOUT"], "bound", r["block_bound"], "yrs", r["years_pos"])

# ---- descriptive
d = {}
s1 = S1 & MV
z = np.select([rsi < 30, rsi < 40, rsi < 50, rsi < 60, rsi < 70], ["<30", "30-40", "40-50", "50-60", "60-70"], ">=70")
d["S1_by_rsi"] = {zz: [int((s1 & (z == zz)).sum()), round(mean(s1 & (z == zz)), 3)] for zz in ("<30", "30-40", "40-50", "50-60", "60-70", ">=70")}
d["S1_by_L"] = {lv: [int((s1 & (LS == lv)).sum()), round(mean(s1 & (LS == lv)), 3)] for lv in ("L46", "L25", "L5")}
top5 = pd.Series(L5[s1]).value_counts().head(8).index
d["S1_by_line5"] = {lv: [int((s1 & (L5 == lv)).sum()), round(mean(s1 & (L5 == lv)), 3)] for lv in top5}
r1 = R1 & MV
d["R1_by_entry_code"] = {cd: [int((r1 & (CODE == cd)).sum()), round(mean(r1 & (CODE == cd)), 3)] for cd in ("T11", "T12")}
d["R1_by_entry_L"] = {lv: [int((r1 & (LS == lv)).sum()), round(mean(r1 & (LS == lv)), 3)] for lv in ("L5", "L46", "L25", "L12", "L34", "L3")}
d["price_bands_MV"] = {k: {bl: [int((m & MV & (bk.band == b)).sum()), round(mean(m & MV & (bk.band == b)), 3)] for b, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89"))}
                       for k, m in {**SINGLE, "R5_events": R5, "R5_control": R5c}.items()}
res["descriptive"] = d
res["verdict_summary"] = {k: v["verdict"] for k, v in res["tests"].items()} | {"first_test": "STOP" if stop else "pass"}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
