"""T46_WEAKOPEN_V1 — the sealed run (SPEC.md, a272804). One run."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21                                                          # noqa: E402
APP = "/Users/sachoki/Desktop/sachoki-desktop/data"
ALPHA = 0.05 / 4
W = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; tk = b.tk; o, h, l, c = b.o, b.h, b.l, b.c
idx = np.arange(n); Y = D.astype("U4")
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute(f"ATTACH '{APP}/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, open o, high hi, low lo, close cl"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2003-12-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) WHERE code IS NOT NULL""").fetchdf()
con.close()
fi = b.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
shp = k & (np.abs(X.cl.to_numpy() / X.o.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(X.hi.to_numpy() / X.lo.to_numpy() - h[j] / l[j]) < 1e-3)
CODE = np.full(n, "", dtype=object); CODE[fi[shp]] = X.code.to_numpy()[shp]; del X; CODE = CODE.astype("U4")
sp = np.r_[False, tk[1:] == tk[:-1]]; PREV = np.where(sp, np.r_[[""], CODE[:-1]], "")
pc = np.where(sp, np.r_[np.nan, c[:-1]], np.nan); atr = b.atrp * c
GAP = (pc - o) / atr; DIP = np.where(h > l, (o - l) / np.where(h > l, h - l, 1), np.nan)
U = b.ok & np.isfinite(A2) & np.isfinite(GAP) & np.isfinite(DIP)
FAM = {"T4": U & (CODE == "T4") & np.char.startswith(PREV, "Z"), "T6": U & (CODE == "T6") & np.char.startswith(PREV, "T")}
GREEN = U & (c > o)
WIN = {w: b.in_window(idx, *r) for w, r in W.items()}; MV = WIN["MINE"] | WIN["VERIFY"]
mA = lambda m: round(float(A2[m].mean()), 3) if m.any() else None


def contrast(xa, da, xb, db_, alpha, nb=5000, mb=20, seed=20261124, block=True):
    days = np.unique(np.r_[da, db_]); ia, ib = np.searchsorted(days, da), np.searchsorted(days, db_)
    sa, wa = np.bincount(ia, xa, len(days)), np.bincount(ia, None, len(days)).astype(float)
    sb, wb = np.bincount(ib, xb, len(days)), np.bincount(ib, None, len(days)).astype(float)
    rng = np.random.default_rng(seed); N = len(days); out = np.empty(nb)
    for bb in range(nb):
        if block:
            ii = np.empty(N, np.int64); i = 0
            while i < N:
                s0 = rng.integers(N); L = rng.geometric(1 / mb); kk = min(L, N - i); ii[i:i + kk] = (s0 + np.arange(kk)) % N; i += kk
        else:
            ii = rng.integers(0, N, N)
        out[bb] = sa[ii].sum() / max(wa[ii].sum(), 1e-9) - sb[ii].sum() / max(wb[ii].sum(), 1e-9)
    return float(np.percentile(out, 100 * alpha))


def terc(E, F):
    q = np.quantile(F[E & WIN["MINE"]], [1 / 3, 2 / 3]); return q, np.searchsorted(q, F, side="right")


res = {"spec": "SPEC.md (a272804)", "protocol": b.protocol, "n": {f: {w: int((E & M).sum()) for w, M in WIN.items()} for f, E in FAM.items()},
       "family_A2": {f: {w: mA(E & M) for w, M in WIN.items()} for f, E in FAM.items()}, "tests": {}, "terciles": {}, "green_control": {}}
log("n", res["n"], res["family_A2"])
for hname, f, fn, F in (("H1_T4_GAP", "T4", "GAP", GAP), ("H2_T4_DIP", "T4", "DIP", DIP), ("H3_T6_GAP", "T6", "GAP", GAP), ("H4_T6_DIP", "T6", "DIP", DIP)):
    E = FAM[f]; q, t = terc(E, F)
    res["terciles"][hname] = {"cuts": [round(float(x), 3) for x in q],
                              **{w: [mA(E & M & (t == i)) for i in range(3)] for w, M in WIN.items()}}
    A, B = E & (t == 2), E & (t == 0)
    mine = float(A2[A & WIN["MINE"]].mean() - A2[B & WIN["MINE"]].mean()); stop = mine < 0.3
    a, bb_ = A & MV, B & MV
    dl = float(A2[a].mean() - A2[bb_].mean()); ver = float(A2[A & WIN["VERIFY"]].mean() - A2[B & WIN["VERIFY"]].mean())
    yy = (pd.Series(A2[a]).groupby(Y[a]).mean() - pd.Series(A2[bb_]).groupby(Y[bb_]).mean()).dropna()
    pos_ = yy.clip(lower=0); share = float(pos_.max() / max(pos_.sum(), 1e-9))
    bound = contrast(A2[a], D[a], A2[bb_], D[bb_], ALPHA); dbound = contrast(A2[a], D[a], A2[bb_], D[bb_], ALPHA, block=False)
    nd = (len(np.unique(D[a])), len(np.unique(D[bb_]))); nt = (len(np.unique(tk[a])), len(np.unique(tk[bb_])))
    sup = (not stop) and dl >= 0.5 and bound > 0 and mine > 0 and ver > 0 and int((yy > 0).sum()) >= 12 and share <= 0.25 and min(nd) >= 200 and min(nt) >= 100
    r = {"first_test_MINE": round(mine, 3), "STOP": bool(stop), "delta_MV": round(dl, 3), "MINE": round(mine, 3), "VERIFY": round(ver, 3),
         "HOLDOUT_nonindependent": round(float(A2[A & WIN["HOLDOUT"]].mean() - A2[B & WIN["HOLDOUT"]].mean()), 3),
         "block_bound": round(bound, 3), "day_bound": round(dbound, 3), "years": f"{int((yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3),
         "days": nd, "tickers": nt, "n": [int(a.sum()), int(bb_.sum())], "yearly": {k_: round(float(v), 2) for k_, v in yy.items()},
         "price_bands_MV": {bl: round(float(A2[a & (b.band == bnd)].mean() - A2[bb_ & (b.band == bnd)].mean()), 3) for bnd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89"))},
         "verdict": "SUPPORTED" if sup else ("WEAK" if ((not stop) and dl >= 0.3 and dbound > 0) else "NULL")}
    res["tests"][hname] = r
    qg, tg = terc(GREEN, F)
    res["green_control"][fn] = {"cuts": [round(float(x), 3) for x in qg], **{w: [mA(GREEN & M & (tg == i)) for i in range(3)] for w, M in WIN.items()}}
    log(hname, r["verdict"], "M/V/H", r["MINE"], r["VERIFY"], r["HOLDOUT_nonindependent"], "MV", r["delta_MV"], "bound", r["block_bound"], "yrs", r["years"])

# ---- 1H agreement (descriptive)
x = duckdb.connect(f"{APP}/studio_1h.duckdb", read_only=True)
Hh = x.execute("""WITH b AS (SELECT ticker, date ts, CAST(date AS DATE) d, open, close, coalesce(nullif(t_sig,''), nullif(z_sig,''), '·') code
                             FROM bars QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe)=1)
                  SELECT ticker, CAST(d AS VARCHAR) d, arg_min(code, ts) c_first, arg_min(open, ts) o_first, arg_max(close, ts) cl_last
                  FROM b GROUP BY ticker, d""").fetchdf()
x.close()
fi = b.rows_of("sym", Hh.ticker.to_numpy(), Hh.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
ok1 = k & (np.abs(Hh.o_first.to_numpy() / o[j] - 1) < 0.01) & (np.abs(Hh.cl_last.to_numpy() / c[j] - 1) < 0.01)
F1 = np.full(n, "", dtype=object); F1[fi[ok1]] = Hh.c_first.to_numpy()[ok1]; F1 = F1.astype("U4"); del Hh
WEAK1 = np.isin(F1, ["T5", "T12", "Z1G", "T11", "Z1"])
res["h1_agreement"] = {}
for f, E in FAM.items():
    for fn, F in (("GAP", GAP), ("DIP", DIP)):
        _, t = terc(E, F); m = E & (F1 != "")
        res["h1_agreement"][f"{f}_{fn}"] = [round(float(WEAK1[m & (t == i)].mean() * 100), 1) for i in range(3)]
log("1H agreement (% weak first-1H code by tercile)", res["h1_agreement"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
