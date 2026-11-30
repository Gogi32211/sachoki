"""HIDDEN_DIV_V1 — the sealed run. usage: backend/.venv/bin/python research_out/hidden_div_v1/test.py <seal16>"""
import os, sys, json, time, hashlib
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; ALPHA = 0.05 / 4
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21, ERAS
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last=W["HOLDOUT"][1]); n = bk.n; D = bk.D; tk = bk.tk
M2 = bk.market_excess(); A2 = bk.A2; R2 = bk.R2; o, h, l, c = bk.o, bk.h, bk.l, bk.c
log("frame", n, "eligible", int(bk.ok.sum()))
# EMA50 per chain on the frame
cs = pd.Series(c); g = pd.Series(tk)
e50 = cs.groupby(g).transform(lambda s: s.ewm(span=50, adjust=False, min_periods=50).mean()).to_numpy()
same5 = np.r_[np.zeros(5, bool), tk[5:] == tk[:-5]]; e50_5 = np.r_[np.full(5, np.nan), e50[:-5]]
UP = (c > e50) & same5 & (e50 > e50_5)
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
P = {}
for side, typs in (("LOW", "('LL','HL')"), ("HIGH", "('HH','LH')")):
    P[side] = con.execute(f"""WITH pv AS (SELECT *, lag(r) OVER w pr, lag(k) OVER w pk FROM y WHERE sw IN {typs} AND r IS NOT NULL AND k IS NOT NULL
                                          WINDOW w AS (PARTITION BY ticker ORDER BY d))
                              SELECT ticker, d, sw, cd, co, chi, clo, ccl, r, k, pr, pk FROM pv WHERE pr IS NOT NULL AND cd IS NOT NULL""").fetchdf()
    log(side, "pivots", len(P[side]))
con.close()
def to_frame(df):
    fi = bk.rows_of("sym", df.ticker.to_numpy(), df.cd.astype(str).to_numpy()); j = np.maximum(fi, 0); hit = fi >= 0
    shape = hit & (np.abs(df.ccl.to_numpy() / df.co.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(df.chi.to_numpy() / df.clo.to_numpy() - h[j] / l[j]) < 1e-3)
    return np.where(shape, fi, -1), float(hit.mean()), float(shape.mean())
def frame(side):
    df = P[side]; fi, hr, sr = to_frame(df); keep = fi >= 0; keep[keep] &= bk.ok[fi[keep]] & np.isfinite(M2[fi[keep]])
    E = pd.DataFrame({"i": fi[keep], "sw": df.sw.to_numpy()[keep], "dr": (df.r - df.pr).to_numpy()[keep], "dk": (df.k - df.pk).to_numpy()[keep], "rsi": df.r.to_numpy()[keep]})
    E["M"] = M2[E.i]; E["A2"] = A2[E.i]; E["R"] = R2[E.i]; E["D"] = D[E.i]; E["tk"] = tk[E.i]; E["band"] = bk.band[E.i]; E["UP"] = UP[E.i]
    ix = E.i.to_numpy(); E["W"] = np.select([bk.in_window(ix, *W["MINE"]), bk.in_window(ix, *W["VERIFY"]), bk.in_window(ix, *W["HOLDOUT"])], ["MINE", "VERIFY", "HOLDOUT"], "")
    return E, {"pivots": len(df), "joined": round(hr, 4), "shape_ok": round(sr, 4), "events": int(len(E))}
EL, infoL = frame("LOW"); EH, infoH = frame("HIGH"); log("joined", infoL, infoH)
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
HL = EL.sw == "HL"; LH = EH.sw == "LH"
ARMS = {"H1": (EL, HL & (EL.dr < 0), HL & ~(EL.dr < 0), +1), "H2": (EL, HL & (EL.dk < 0), HL & ~(EL.dk < 0), +1),
        "H3": (EL, HL & (EL.dr < 0) & EL.UP, HL & ~(EL.dr < 0) & EL.UP, +1), "H4": (EH, LH & (EH.dr > 0), LH & ~(EH.dr > 0), -1)}
def d_of(E, a, b, w, col="M"):
    return float(E[col][a & (E.W == w)].mean() - E[col][b & (E.W == w)].mean())
res = {"name": SP["name"], "seal": SEAL, "joined": {"LOW": infoL, "HIGH": infoH},
       "shares": {"HL_of_low": round(float(HL.mean()), 3), "hidden_rsi_of_HL": round(float((EL.dr[HL] < 0).mean()), 3), "hidden_cci_of_HL": round(float((EL.dk[HL] < 0).mean()), 3),
                  "LH_of_high": round(float(LH.mean()), 3), "hidden_bear_of_LH": round(float((EH.dr[LH] > 0).mean()), 3)}}
ft = d_of(*ARMS["H1"][:3], "MINE"); stop = ft < 0.19; res["first_test"] = {"H1_MINE_delta": round(ft, 3), "STOP": bool(stop)}; log("first test", res["first_test"])
res["tests"] = {}
for hn, (E, a, b, s) in ARMS.items():
    MV = E.W.isin(["MINE", "VERIFY"]); A, B = E[a & MV], E[b & MV]
    dl = float(A.M.mean() - B.M.mean()); mine = d_of(E, a, b, "MINE"); ver = d_of(E, a, b, "VERIFY"); hold = d_of(E, a, b, "HOLDOUT")
    q = 100 * ALPHA if s > 0 else 100 * (1 - ALPHA)
    bb = contrast(A.M.to_numpy(), A.D.to_numpy(), B.M.to_numpy(), B.D.to_numpy(), q); dbb = contrast(A.M.to_numpy(), A.D.to_numpy(), B.M.to_numpy(), B.D.to_numpy(), q, block=False)
    yy = (A.groupby(A.D.str[:4]).M.mean() - B.groupby(B.D.str[:4]).M.mean()).dropna()
    nd, nt = A.D.nunique(), A.tk.nunique()
    bull_stopped = stop and hn in ("H1", "H2", "H3")
    ok = (not bull_stopped) and s * dl >= 0.19 and s * bb > 0 and s * mine > 0 and s * ver > 0 and nd >= 200 and nt >= 100
    v = "SUPPORTED" if ok else ("WEAK" if (not bull_stopped and s * dl >= 0.095 and s * dbb > 0) else "NULL")
    eras = {}
    for nm, lo, hi in ERAS:
        m1 = a & (E.D >= lo) & (E.D <= hi); m0 = b & (E.D >= lo) & (E.D <= hi)
        eras[nm] = round(float(E.M[m1].mean() - E.M[m0].mean()), 3) if m1.sum() >= 30 else None
    res["tests"][hn] = {"n": [int(len(A)), int(len(B))], "delta_M": round(dl, 3), "MINE": round(mine, 3), "VERIFY": round(ver, 3), "HOLDOUT": round(hold, 3),
                        "block_bound": round(bb, 3), "day_bound": round(dbb, 3), "days": int(nd), "tickers": int(nt),
                        "years_claimed": f"{int((s * yy > 0).sum())}/{len(yy)}", "raw_arm": round(float(A.R.mean()), 3), "raw_base": round(float(B.R.mean()), 3),
                        "raw_med_arm": round(float(A.R.median()), 3), "raw_med_base": round(float(B.R.median()), 3),
                        "A2_delta": round(float(A.A2.mean() - B.A2.mean()), 3), "eras": eras,
                        "bands": {bl: round(float(A.M[A.band == bi].mean() - B.M[B.band == bi].mean()), 3) for bi, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89"))},
                        "verdict": ("STOPPED → NULL" if bull_stopped else v)}
    log(hn, res["tests"][hn]["verdict"], "Δ", round(dl, 3), "M/V/H", round(mine, 3), round(ver, 3), round(hold, 3), "bb", round(bb, 3), "yrs", res["tests"][hn]["years_claimed"])
X = EL[HL & EL.W.isin(["MINE", "VERIFY"])]; z = pd.cut(X.rsi, [-1, 30, 40, 50, 60, 101], right=False)
res["descriptive_rsi_zone_H1"] = {str(k): [int(((z == k) & (X.dr < 0)).sum()), round(float(X.M[(z == k) & (X.dr < 0)].mean() - X.M[(z == k) & ~(X.dr < 0)].mean()), 3)] for k in z.cat.categories}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("wrote RESULT.json")
