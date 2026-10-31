"""T6_RSICCI_V1 — the sealed run (SPEC.md, 900e150). One run; HOLDOUT descriptive."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21                                                          # noqa: E402
W = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
ALPHA = 0.05 / 3
RB, CB = [40, 50, 60, 70], [-100, 0, 100]
RL = ["R<40", "R40-50", "R50-60", "R60-70", "R>=70"]; CL = ["C<-100", "C-100..0", "C0..100", "C>=100"]
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; R2 = b.R2; tk = b.tk
o, h, l, c = b.o, b.h, b.l, b.c
log("Book21 eligible", int(b.ok.sum()))

# ---- codes (shape-checked, joined on (sym, d))
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, open o, high hi, low lo, close cl"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2003-12-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) WHERE code IS NOT NULL""").fetchdf()
con.close(); log("db bars with code", len(X))
fi = b.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
shp = k & (np.abs(X.cl.to_numpy() / X.o.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(X.hi.to_numpy() / X.lo.to_numpy() - h[j] / l[j]) < 1e-3)
CODE = np.full(n, "", dtype=object); CODE[fi[shp]] = X.code.to_numpy()[shp]
shape_share = round(float(shp.sum() / max(k.sum(), 1)), 4); del X
CODE = CODE.astype("U4")
same_prev = np.r_[False, tk[1:] == tk[:-1]]
PREV = np.where(same_prev, np.r_[[""], CODE[:-1]], "")

# ---- RSI (frame) + CCI(20) app formula per chain
rsi = b.rsi.astype(float)
tp = pd.Series((h + l + c) / 3.0); g = pd.Series(tk)
sma = tp.groupby(g).transform(lambda s: s.rolling(20, min_periods=20).mean())
md = (tp - sma).abs().groupby(g).transform(lambda s: s.rolling(20, min_periods=20).mean())
cci = ((tp - sma) / (0.015 * md.replace(0, 1e-10))).to_numpy()
log("cci done", int(np.isfinite(cci).sum()))

U = b.ok & (CODE != "") & np.isfinite(A2) & np.isfinite(rsi) & np.isfinite(cci)
ri = np.searchsorted(RB, rsi, side="right"); ci = np.searchsorted(CB, cci, side="right"); CELL = ri * 4 + ci
WIN = {w: b.in_window(np.arange(n), *r) for w, r in W.items()}
T6 = CODE == "T6"
FAM = {"all": U & T6 & (np.char.str_len(PREV) > 0) & (np.char.startswith(PREV, "T")),
       "T5": U & T6 & (PREV == "T5"), "T9": U & T6 & (PREV == "T9")}
MINN = {"all": 300, "T5": 100, "T9": 100}
res = {"spec": "SPEC.md (900e150)", "protocol": b.protocol, "shape_check_pass_share": shape_share,
       "coverage": {w: {"eligible": int((b.ok & np.isfinite(A2) & M).sum()), "U": int((U & M).sum()),
                        **{f"n_{f}": int((E & M).sum()) for f, E in FAM.items()}} for w, M in WIN.items()},
       "T6_any_prev": {w: int((U & T6 & WIN[w]).sum()) for w in W}}
log("coverage", res["coverage"])


def grid(E, M):
    out = {}
    for r in range(5):
        for q in range(4):
            cm = CELL == r * 4 + q; e = E & M & cm; z = U & M & cm
            out[f"{RL[r]}|{CL[q]}"] = {"n": int(e.sum()), "A2": round(float(A2[e].mean()), 3) if e.any() else None,
                                       "zone_A2": round(float(A2[z].mean()), 3) if z.any() else None,
                                       "medR2": round(float(np.nanmedian(R2[e])), 3) if e.any() else None}
    return out


def boot(x, d, alpha, nb=5000, mb=20, seed=20261124, block=True):
    days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix).astype(float)
    rng = np.random.default_rng(seed); N = len(days); out = np.empty(nb)
    for bb in range(nb):
        if block:
            idx = np.empty(N, np.int64); i = 0
            while i < N:
                s0 = rng.integers(N); L = rng.geometric(1 / mb); kk = min(L, N - i); idx[i:i + kk] = (s0 + np.arange(kk)) % N; i += kk
        else:
            idx = rng.integers(0, N, N)
        out[bb] = s[idx].sum() / w[idx].sum()
    return float(np.percentile(out, 100 * alpha))


# ---- grids
res["grid"] = {f: {w: grid(E, M) for w, M in WIN.items()} for f, E in FAM.items()}

# ---- deciding first test
g0 = res["grid"]["all"]["MINE"]; ok_cells = {k_: v for k_, v in g0.items() if v["n"] >= 300}
spread = max(v["A2"] for v in ok_cells.values()) - min(v["A2"] for v in ok_cells.values())
STOP = spread < 0.5
res["first_test"] = {"cells_n_ge_300": len(ok_cells), "max": max(ok_cells.items(), key=lambda kv: kv[1]["A2"])[0],
                     "min": min(ok_cells.items(), key=lambda kv: kv[1]["A2"])[0], "spread": round(spread, 3), "STOP": bool(STOP)}
log("first test", res["first_test"])

# ---- hypotheses
Y = D.astype("U4"); res["tests"] = {}
for f, E in FAM.items():
    gm = res["grid"][f]["MINE"]; cand = {k_: v for k_, v in gm.items() if v["n"] >= MINN[f]}
    if not cand:
        res["tests"][f"H_{f}"] = {"verdict": "NULL", "reason": "no cell reaches MINE n"}; continue
    best = max(cand.items(), key=lambda kv: kv[1]["A2"])[0]
    r_, q_ = RL.index(best.split("|")[0]), CL.index(best.split("|")[1]); cm = CELL == r_ * 4 + q_
    e = E & WIN["VERIFY"] & cm; z = U & WIN["VERIFY"] & cm
    x = A2[e]; mean = float(x.mean()) if e.any() else float("nan")
    yy = pd.Series(x).groupby(Y[e]).mean(); pos_ = yy.clip(lower=0); share = float(pos_.max() / max(pos_.sum(), 1e-9)) if len(yy) else 1.0
    bound = boot(x, D[e], ALPHA) if e.sum() > 1 else float("nan"); dbound = boot(x, D[e], ALPHA, block=False) if e.sum() > 1 else float("nan")
    lift = mean - float(A2[z].mean())
    nd, nt = len(np.unique(D[e])), len(np.unique(tk[e]))
    sup = (not STOP) and mean >= 0.5 and bound > 0 and int((yy > 0).sum()) >= 6 and share <= 0.25 and nd >= 100 and nt >= 100 and lift > 0
    weak = (not STOP) and mean >= 0.3 and dbound > 0
    rb_only = E & WIN["VERIFY"] & (ri == r_); cb_only = E & WIN["VERIFY"] & (ci == q_)
    hm = E & WIN["HOLDOUT"] & cm
    pb = {}
    for bnd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89")):
        m = e & (b.band == bnd); pb[bl] = {"n": int(m.sum()), "A2": round(float(A2[m].mean()), 3) if m.any() else None}
    res["tests"][f"H_{f}"] = {
        "cell": best, "MINE": gm[best], "n": int(e.sum()), "mean": round(mean, 3), "median_A2": round(float(np.nanmedian(x)), 3),
        "block_bound": round(bound, 3), "day_bound": round(dbound, 3), "years_pos": f"{int((yy > 0).sum())}/{len(yy)}",
        "max_year_share": round(share, 3), "days": nd, "tickers": nt, "zone_A2": round(float(A2[z].mean()), 3), "lift_over_zone": round(lift, 3),
        "rsi_band_only_A2": round(float(A2[rb_only].mean()), 3), "cci_band_only_A2": round(float(A2[cb_only].mean()), 3),
        "family_VERIFY_A2": round(float(A2[E & WIN["VERIFY"]].mean()), 3),
        "HOLDOUT": {"n": int(hm.sum()), "A2": round(float(A2[hm].mean()), 3) if hm.any() else None,
                    "zone_A2": round(float(A2[U & WIN["HOLDOUT"] & cm].mean()), 3)},
        "price_bands_VERIFY": pb, "yearly": {k_: round(float(v), 2) for k_, v in yy.items()},
        "verdict": "SUPPORTED" if sup else ("WEAK" if weak else "NULL")}
    log(f"H_{f}", res["tests"][f"H_{f}"]["verdict"], best, "V mean", round(mean, 3), "bound", round(bound, 3), "lift", round(lift, 3))

# worst cells (descriptive)
res["worst_cell_MINE"] = {}
for f in FAM:
    cand = {k_: v for k_, v in res["grid"][f]["MINE"].items() if v["n"] >= MINN[f]}
    if cand:
        wc = min(cand.items(), key=lambda kv: kv[1]["A2"])[0]
        res["worst_cell_MINE"][f] = {"cell": wc, "MINE": cand[wc], "VERIFY": res["grid"][f]["VERIFY"][wc], "HOLDOUT": res["grid"][f]["HOLDOUT"][wc]}
res["family_A2"] = {f: {w: round(float(A2[E & M].mean()), 3) for w, M in WIN.items()} for f, E in FAM.items()}
res["all_U_A2"] = {w: round(float(A2[U & M].mean()), 3) for w, M in WIN.items()}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
