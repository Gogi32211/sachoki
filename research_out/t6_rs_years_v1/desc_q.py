"""T3/T6 x RS by QUARTER (copy of desc.py with quarter periods) — DESCRIPTIVE only (no seal, no verdict). Book21 A2.
RS+ = close/SPY > EWM200 of that ratio (min 120 bars), known at close t, entry open t+1.
Control for the RS context: every RS+ bar on the same day (excess = A2 - same-day RS+ mean)."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21                                                          # noqa: E402
APP = "/Users/sachoki/Desktop/sachoki-desktop/data"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; tk = b.tk; o, h, l, c = b.o, b.h, b.l, b.c
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute(f"ATTACH '{APP}/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,''), '') code, open o, high hi, low lo, close cl"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2003-12-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) WHERE code IN ('T6','T3')""").fetchdf()
fi = b.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
shp = k & (np.abs(X.cl.to_numpy() / X.o.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(X.hi.to_numpy() / X.lo.to_numpy() - h[j] / l[j]) < 1e-3)
CODE = np.full(n, "", dtype=object); CODE[fi[shp]] = X.code.to_numpy()[shp]; CODE = CODE.astype("U4"); del X
S = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM h.bars WHERE ticker='SPY' AND date<='2021-12-31'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
P = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM p.bars WHERE ticker='SPY'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
con.close()
ov = S.merge(P, on="d", suffixes=("_h", "_p")); scale = float((ov.close_h / ov.close_p).median())
spy = pd.concat([S.set_index("d").close, (P[P.d >= "2022-01-01"].set_index("d").close * scale)]).sort_index()
G = pd.Series(tk); ratio = c / pd.Series(D).map(spy).to_numpy(float)
ema = pd.Series(ratio).groupby(G).transform(lambda s: s.ewm(span=200, adjust=False, min_periods=120).mean()).to_numpy()
RSk = np.isfinite(ema) & np.isfinite(ratio)
U = b.ok & np.isfinite(A2) & RSk
RSP = U & (ratio > ema); RSM = U & (ratio <= ema)
log("features done")

# same-day RS+ / RS- means (control for the context itself)
du, di = np.unique(D, return_inverse=True)
def day_mean(m):
    s = np.bincount(di[m], A2[m], len(du)); w = np.bincount(di[m], None, len(du)); return np.where(w > 0, s / np.maximum(w, 1), np.nan)
DM = {"RS+": day_mean(RSP), "RS-": day_mean(RSM), "ALL": day_mean(U)}
Y = np.char.add(np.char.add(D.astype("U4"), "Q"), ((pd.Series(D).str[5:7].astype(int) - 1) // 3 + 1).astype(str).to_numpy().astype("U1")); rng = np.random.default_rng(20261101)

def boot(x, d, nb=2000):                      # day-clustered bootstrap of the mean
    dd, ii = np.unique(d, return_inverse=True); s = np.bincount(ii, x); w = np.bincount(ii).astype(float); N = len(dd)
    out = np.empty(nb)
    for q in range(nb):
        z = rng.integers(0, N, N); out[q] = s[z].sum() / w[z].sum()
    return [round(float(np.percentile(out, 2.5)), 3), round(float(np.percentile(out, 97.5)), 3)]

rows, summ = [], {}
for nm, m, ctl in (("T6&RS+", U & (CODE == "T6") & (ratio > ema), "RS+"), ("T6&RS-", U & (CODE == "T6") & (ratio <= ema), "RS-"),
                   ("T6", U & (CODE == "T6"), "ALL"), ("T3", U & (CODE == "T3"), "ALL"), ("T3&RS-", U & (CODE == "T3") & (ratio <= ema), "RS-"), ("T3&RS+", U & (CODE == "T3") & (ratio > ema), "RS+"),
                   ("RS+ (all bars)", RSP, None), ("RS- (all bars)", RSM, None)):
    a = A2[m]; ex = a - DM[ctl][di[m]] if ctl else None
    df = pd.DataFrame({"Y": Y[m], "a": a, "ex": ex if ex is not None else np.nan, "tk": tk[m], "d": D[m]})
    g = df.groupby("Y").agg(n=("a", "size"), A2=("a", "mean"), med=("a", "median"), win=("a", lambda s: (s > 0).mean() * 100),
                            ex=("ex", "mean"), days=("d", "nunique"), tickers=("tk", "nunique"))
    g["sig"] = nm; rows.append(g.reset_index())
    eras = {e: round(float(a[(Y[m] >= lo) & (Y[m] <= hi + "Q9")].mean()), 3) for e, lo, hi in (("2004-12", "2004", "2012"), ("2013-21", "2013", "2021"), ("2022-26", "2022", "2026"))}
    summ[nm] = {"n": int(m.sum()), "A2": round(float(a.mean()), 3), "A2_CI": boot(a, D[m]), "median": round(float(np.median(a)), 2),
                "win%": round(float((a > 0).mean() * 100), 1), "eras": eras,
                "years_pos": f"{int((g.A2[g.n >= 100] > 0).sum())}/{int((g.n >= 50).sum())}"}
    if ctl:
        summ[nm].update({"excess_vs_sameday_" + ctl: round(float(ex.mean()), 3), "excess_CI": boot(ex, D[m]),
                         "excess_years_pos": f"{int((g.ex[g.n >= 100] > 0).sum())}/{int((g.n >= 50).sum())}"})
    log(nm, summ[nm])
T = pd.concat(rows); T.to_csv(f"{H}/quarters.csv", index=False, float_format="%.3f")
json.dump(summ, open(f"{H}/RESULT_quarters.json", "w"), indent=1); log("written")
