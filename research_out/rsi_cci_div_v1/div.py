"""RSI_CCI_DIV_V1 — the sealed run (SPEC.md, aa4b10b). One run; HOLDOUT descriptive."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book2                                                          # noqa: E402
F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
MINE, VER, HOLD = ("2004-01-02", "2012-12-31"), ("2013-01-02", "2021-12-31"), ("2022-01-03", "2026-10-28")
ALPHA = 0.05 / 6
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book2(first="2004-01-02", last="2026-10-28", hist=F26)
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2
o, h, l, c = bk.o, bk.h, bk.l, bk.c
log("frame", n, "eligible", int(bk.ok.sum()))

# ---- pivots + confirmation bar (i+3) from the stitched DB
con = duckdb.connect(); con.execute("SET memory_limit='7GB'"); con.execute("SET threads=6")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS hh (READ_ONLY)")
con.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, open o, high hi, low lo, close cl, rsi_14 r, cci_20 k, swing_type_3 sw"
con.execute(f"""CREATE TEMP TABLE y AS
  WITH x AS (SELECT * FROM (SELECT {SEL} FROM hh.bars WHERE universe<>'index' AND date>='2003-09-01' AND date<='2021-12-31'
                            QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                            UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                            QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1))
  SELECT ticker, d, r, k, sw, lead(d, 3) OVER w cd, lead(o, 3) OVER w co, lead(hi, 3) OVER w chi, lead(lo, 3) OVER w clo, lead(cl, 3) OVER w ccl
  FROM x WINDOW w AS (PARTITION BY ticker ORDER BY d)""")
log("db rows", con.execute("SELECT count(*) FROM y").fetchone()[0])
P = {}
for side, typ, other in (("LL", "LL", "HL"), ("HH", "HH", "LH")):
    P[side] = con.execute(f"""WITH pv AS (SELECT *, lag(r) OVER w pr, lag(k) OVER w pk FROM y WHERE sw IN ('{typ}', '{other}') AND r IS NOT NULL AND k IS NOT NULL
                                          WINDOW w AS (PARTITION BY ticker ORDER BY d))
                              SELECT ticker, d, cd, co, chi, clo, ccl, r, k, pr, pk FROM pv WHERE sw='{typ}' AND pr IS NOT NULL AND cd IS NOT NULL""").fetchdf()
    log(side, "pivots with a previous same-side pivot and a confirmation bar", len(P[side]))
con.close()
TKU = np.unique(tk); TKC = np.searchsorted(TKU, tk); DAYS = np.unique(D); DC = np.searchsorted(DAYS, D)
KEYS = TKC.astype(np.int64) * 10000 + DC; ORD = np.argsort(KEYS, kind="stable"); SK = KEYS[ORD]


def to_frame(df):
    xt = np.searchsorted(TKU, df.ticker.to_numpy()); ok = xt < len(TKU); ok[ok] &= TKU[xt[ok]] == df.ticker.to_numpy()[ok]
    xd = df.cd.to_numpy().astype(str); xdc = np.searchsorted(DAYS, xd); okd = xdc < len(DAYS); okd[okd] &= DAYS[xdc[okd]] == xd[okd]
    q = xt.astype(np.int64) * 10000 + xdc; pos = np.minimum(np.searchsorted(SK, q), len(SK) - 1); hit = ok & okd & (SK[pos] == q)
    fi = np.where(hit, ORD[pos], -1); j = np.maximum(fi, 0)
    shape = hit & (np.abs(df.ccl.to_numpy() / df.co.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(df.chi.to_numpy() / df.clo.to_numpy() - h[j] / l[j]) < 1e-3)
    return np.where(shape, fi, -1), float(hit.mean()), float(shape.mean())


win = lambda ix, w: bk.in_window(ix, *w)
res = {"spec": "SPEC.md (aa4b10b)", "sides": {}}
ARMS = ("CCI_ONLY", "RSI_ONLY", "BOTH", "NONE")
EV = {}
for side, df in P.items():
    fi, hitr, shr = to_frame(df)
    s = 1 if side == "LL" else -1                   # LL: osc higher = divergence; HH: osc lower
    rd = (s * (df.r - df.pr) > 0).to_numpy(); kd = (s * (df.k - df.pk) > 0).to_numpy()
    arm = np.select([kd & ~rd, rd & ~kd, rd & kd], ["CCI_ONLY", "RSI_ONLY", "BOTH"], "NONE")
    keep = fi >= 0; keep[keep] &= bk.ok[fi[keep]] & np.isfinite(A2[fi[keep]])
    E = pd.DataFrame({"i": fi[keep], "arm": arm[keep], "rsi": df.r.to_numpy()[keep], "dk": (df.k - df.pk).to_numpy()[keep], "dr": (df.r - df.pr).to_numpy()[keep]})
    E["A2"] = A2[E.i]; E["D"] = D[E.i]; E["tk"] = tk[E.i]; E["band"] = bk.band[E.i]
    E["W"] = np.select([win(E.i.to_numpy(), MINE), win(E.i.to_numpy(), VER), win(E.i.to_numpy(), HOLD)], ["MINE", "VERIFY", "HOLDOUT"], "")
    EV[side] = E
    res["sides"][side] = {"pivots": len(df), "joined_share": round(hitr, 4), "shape_ok_share": round(shr, 4), "events_eligible": int(len(E)),
                          "arm_share": {a: round(float((E.arm == a).mean()), 4) for a in ARMS}}
    log(side, res["sides"][side])


def contrast(xa, da, xb, db_, q, nb=5000, mb=20, seed=20261124, block=True):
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
    return float(np.percentile(out, q))


# ---- deciding first test (MINE)
ft = {}
for side, E in EV.items():
    s = 1 if side == "LL" else -1; m = E.W == "MINE"; base = E.A2[m & (E.arm == "NONE")].mean()
    for a in ARMS[:3]:
        ft[f"{side}_{a}"] = round(float(E.A2[m & (E.arm == a)].mean() - base), 3)
stop = not any((1 if k.startswith("LL") else -1) * v >= 0.5 for k, v in ft.items())
res["first_test"] = {"MINE_delta_vs_NONE": ft, "STOP": bool(stop)}; log("first test", res["first_test"])

# ---- hypotheses
res["tests"] = {}
for side, E in EV.items():
    s = 1 if side == "LL" else -1; MV = E.W.isin(["MINE", "VERIFY"])
    for a in ARMS[:3]:
        A, B = E[MV & (E.arm == a)], E[MV & (E.arm == "NONE")]
        dl = float(A.A2.mean() - B.A2.mean())
        Y = lambda X: X.groupby(X.D.str[:4]).A2.mean()
        yy = (Y(A) - Y(B)).dropna(); pos = (s * yy).clip(lower=0); share = float(pos.max() / max(pos.sum(), 1e-9))
        mine = float(A.A2[A.W == "MINE"].mean() - B.A2[B.W == "MINE"].mean()); ver = float(A.A2[A.W == "VERIFY"].mean() - B.A2[B.W == "VERIFY"].mean())
        q = 100 * ALPHA if s > 0 else 100 * (1 - ALPHA)
        bound = contrast(A.A2.to_numpy(), A.D.to_numpy(), B.A2.to_numpy(), B.D.to_numpy(), q)
        dbound = contrast(A.A2.to_numpy(), A.D.to_numpy(), B.A2.to_numpy(), B.D.to_numpy(), q, block=False)
        nd = (A.D.nunique(), B.D.nunique()); nt = (A.tk.nunique(), B.tk.nunique())
        ok = (not stop) and s * dl >= 0.5 and s * bound > 0 and s * mine > 0 and s * ver > 0 and int((s * yy > 0).sum()) >= 12 and share <= 0.25 and min(nd) >= 200 and min(nt) >= 100
        Hh = E[E.W == "HOLDOUT"]
        r = {"n": [len(A), len(B)], "delta": round(dl, 3), "MINE": round(mine, 3), "VERIFY": round(ver, 3), "block_bound": round(bound, 3), "day_bound": round(dbound, 3),
             "years_claimed_side": f"{int((s * yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3), "days": nd, "tickers": nt,
             "arm_A2": round(float(A.A2.mean()), 3), "none_A2": round(float(B.A2.mean()), 3),
             "HOLDOUT": round(float(Hh.A2[Hh.arm == a].mean() - Hh.A2[Hh.arm == "NONE"].mean()), 3), "n_HOLDOUT": int((Hh.arm == a).sum()),
             "yearly": {k: round(float(v), 2) for k, v in yy.items()},
             "verdict": "SUPPORTED" if ok else ("WEAK" if (not stop and s * dl >= 0.3 and s * dbound > 0) else "NULL")}
        res["tests"][f"{side}_{a}"] = r
        log(f"{side}_{a}", r["verdict"], "Δ", r["delta"], "M/V/H", r["MINE"], r["VERIFY"], r["HOLDOUT"], "bound", r["block_bound"], "yrs", r["years_claimed_side"], "n", r["n"])

# ---- descriptive
desc = {}
for side, E in EV.items():
    MV = E.W.isin(["MINE", "VERIFY"]); X = E[MV]
    zone = pd.cut(X.rsi, [-1, 30, 50, 70, 101], right=False, labels=["<30", "30-50", "50-70", ">=70"])
    desc[side] = {"by_rsi_zone": {str(z): {a: [int(((zone == z) & (X.arm == a)).sum()), round(float(X.A2[(zone == z) & (X.arm == a)].mean()), 3)] for a in ARMS} for z in zone.cat.categories},
                  "by_price_band": {bl: {a: [int(((X.band == b) & (X.arm == a)).sum()), round(float(X.A2[(X.band == b) & (X.arm == a)].mean()), 3)] for a in ARMS}
                                    for b, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89"))},
                  "arm_A2_by_window": {w: {a: round(float(E.A2[(E.W == w) & (E.arm == a)].mean()), 3) for a in ARMS} for w in ("MINE", "VERIFY", "HOLDOUT")}}
    co = X[X.arm == "CCI_ONLY"]
    if len(co):
        t = np.quantile(np.abs(co.dk), [1 / 3, 2 / 3]); g = np.searchsorted(t, np.abs(co.dk))
        desc[side]["cci_only_size_terciles"] = {"cuts": [round(float(v), 1) for v in t], "A2": [round(float(co.A2[g == i].mean()), 3) for i in range(3)], "n": [int((g == i).sum()) for i in range(3)]}
    if side == "LL":
        naked = (X.dr > 0) & (X.rsi < 45)
        desc[side]["naked_div_overlap"] = {"n": int(naked.sum()), "A2": round(float(X.A2[naked].mean()), 3),
                                           "share_RSI_ONLY": round(float((X.arm[naked] == "RSI_ONLY").mean()), 3), "share_BOTH": round(float((X.arm[naked] == "BOTH").mean()), 3)}
res["descriptive"] = desc
res["verdict_summary"] = {k: v["verdict"] for k, v in res["tests"].items()} | {"first_test": "STOP" if stop else "pass"}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
