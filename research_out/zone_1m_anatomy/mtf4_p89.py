"""MTF4_P89 — DESCRIPTIVE (not sealed): does P89 on several timeframes the same session (1D / 4H / 1H / 15m) start a move?
User 2026-11-21: "maybe if P89 crosses on three timeframes, the move begins" — anywhere, in and out of zones.
P89 (each TF) = open < EMA89(close) < close (combo_engine cx89), EMA over each TF's own bar series from 2003-09.
Lower TFs from hist_{4h,1h,15m}.duckdb (READ_ONLY, regular session); a TF flag = any P89 bar of that TF in the session.
Universe: point-in-time liquid-500 (first pass, user rule), Book21-eligible. Outcomes READ for 2004-01..2012-12 (MINE, purged) ONLY.
Outcomes: M = Book60 market-excess; M20 = 20-day hold (close_{t+20}/open_{t+1}) minus same-day mean; both also cell-demeaned
(Mc, M20c) within year × $-vol quintile × ATR quintile. Day-cluster bootstrap CI.
Prior: project_p_signal_no_edge — same-day multi-TF P55/P66 confluence on the 5-yr DB = 0 on an MFE proxy.
usage: backend/.venv/bin/python research_out/zone_1m_anatomy/mtf4_p89.py"""
import os, sys, json
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21  # noqa: E402
rng = np.random.default_rng(20261124)


@njit(cache=False)
def p89(tid, o, c):
    n = len(c); out = np.zeros(n, np.bool_); a = 2.0 / 90.0; e = c[0]
    for i in range(n):
        if i == 0 or tid[i] != tid[i - 1]:
            e = c[i]; continue
        e = a * c[i] + (1 - a) * e
        out[i] = (o[i] < e) and (c[i] > e)
    return out


bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; c = bk.c; o = bk.o; D = bk.D; EL = bk.ok & np.isfinite(bk.market_excess()); idx = np.arange(n)
M = bk.market_excess(); sym = bk.B["sym"].to_numpy()
sid = np.repeat(np.arange(len(bk.starts)), np.diff(np.r_[bk.starts, n])); en = np.repeat(np.r_[bk.starts[1:], n], np.diff(np.r_[bk.starts, n]))
E89 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=89, adjust=False).mean()).to_numpy(); F = {"1D": (o < E89) & (c > E89)}
R = duckdb.connect().execute("""select sym, d, rank() over (partition by d order by close*avg_vol_20d desc) rk
    from read_parquet('/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet')
    where close >= 8 and close*avg_vol_20d >= 3e6 and d <= '2012-12-31'""").df()
R["d"] = R.d.astype(str); R = R[R.rk <= 500]; L5 = np.zeros(n, bool); r5 = bk.rows_of("sym", R.sym.to_numpy(), R.d.to_numpy()); L5[r5[r5 >= 0]] = True
SYMS = sorted(R.sym.unique()); print("liquid-500 symbols 2004-12:", len(SYMS), flush=True)
COV = {}
for tf in ("4h", "1h", "15m"):
    con = duckdb.connect(); con.execute(f"ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_{tf}.duckdb' AS s (READ_ONLY)")
    Fl = np.zeros(n, bool); Cv = np.zeros(n, bool); nb = 0
    for b in range(0, len(SYMS), 100):
        lst = ",".join("'" + s.replace("'", "''") + "'" for s in SYMS[b:b + 100])
        X = con.execute(f"""select dense_rank() over (order by ticker) tid, ticker, cast(cast(date as date) as varchar) d, open o, close cl
            from s.bars where ticker in ({lst}) and universe <> 'index' and date < '2013-01-01'
            qualify row_number() over (partition by ticker, date order by universe) = 1 order by ticker, date""").fetchdf()
        if not len(X):
            continue
        X["p"] = p89(X.tid.to_numpy(), X.o.to_numpy(float), X.cl.to_numpy(float)); nb += len(X)
        G = X.groupby(["ticker", "d"], sort=False).p.any().reset_index()
        rr = bk.rows_of("sym", G.ticker.to_numpy(), G.d.to_numpy()); k_ = rr >= 0
        Fl[rr[k_]] = G.p.to_numpy()[k_]; Cv[rr[k_]] = True
    F[tf.upper() if tf != "15m" else "15m"] = Fl; COV[tf] = Cv
    print(tf, "bars", nb, "Book21 rows covered", int(Cv.sum()), "with P89", int(Fl.sum()), flush=True)
F = {"1D": F["1D"], "4H": F["4H"], "1H": F["1H"], "15m": F["15m"]}
W = bk.in_window(idx, "2004-01-02", "2012-12-31")
U = EL & L5 & W & COV["4h"] & COV["1h"] & COV["15m"]
j = np.flatnonzero(U); print("analysis rows", len(j), flush=True)
yrs = pd.Series(D).str[:4].to_numpy(); dv = c * bk.B["avg_vol_20d"].to_numpy(float)
df = pd.DataFrame({"j": j, "d": D[j], "yr": yrs[j], "M": M[j]})
jj = j + 20; ok20 = (jj < en[j]) & (j + 1 < en[j]); r20 = np.full(len(j), np.nan); r20[ok20] = (c[jj[ok20]] / o[j[ok20] + 1] - 1) * 100
df["r20"] = r20; df["M20"] = df.r20 - df.groupby("d").r20.transform("mean"); df["raw60"] = bk.R2[j]
df["dvq"] = df.groupby("yr")["j"].transform(lambda s: pd.qcut(dv[s.to_numpy()].argsort().argsort(), 5, labels=False))
df["aq"] = np.asarray(bk.aq(j)); df["cell"] = df.yr + "_" + df.dvq.astype(str) + "_" + df.aq.astype(str)
for k in ("M", "M20"):
    df[k + "c"] = df[k] - df.groupby("cell")[k].transform("mean")
for tf, a in F.items():
    df[tf] = a[j]
df["n_tf"] = df[list(F)].sum(1)
df["combo"] = df[list(F)].apply(lambda r: "+".join(t for t in F if r[t]) or "none", axis=1)
# CAUSAL zone state at t: an ACTIVE zone = detected (tm <= t) and not yet broken (t < break bar, or < tm + 60).
# (The first version used t0-19..break, i.e. box days known only later + the break bar itself = lookahead; replaced.)
Z = pd.read_parquet(f"{H}/data/zones.parquet", columns=["t0", "bk", "tm"]); inz = np.zeros(n, bool)
for b, t in zip(Z.bk.to_numpy(), Z.tm.to_numpy()):
    inz[t:(b if b > 0 else t + 60)] = True
df["zone"] = np.where(inz[j], "active zone", "no active zone")
df.to_parquet(f"{H}/data/mtf4_rows.parquet", index=False)


def stat(x, name):
    r = {"group": name, "n": len(x), "days": x.d.nunique(), "share%": round(len(x) / len(df) * 100, 2)}
    for k in ("Mc", "M20c"):
        v = x[k].dropna()
        if len(v) < 30:
            continue
        ud, di = np.unique(x.loc[v.index, "d"], return_inverse=True); s_ = np.bincount(di, v.to_numpy()); w_ = np.bincount(di).astype(float)
        bs = [(lambda I: s_[I].sum() / w_[I].sum())(rng.integers(0, len(ud), len(ud))) for _ in range(400)]
        yr = v.groupby(x.loc[v.index, "yr"]).mean()
        r[k] = round(v.mean(), 3); r[k + "_ci"] = f"[{np.percentile(bs, 2.5):.2f}, {np.percentile(bs, 97.5):.2f}]"; r[k + "_yrs+"] = f"{int((yr > 0).sum())}/{len(yr)}"
    r["raw60_mean"] = round(x.raw60.mean(), 2); r["raw60_med"] = round(x.raw60.median(), 2); r["r20_med"] = round(x.r20.median(), 2)
    return r


out = {"note": "descriptive; liquid-500; outcomes 2004-01..2012-12 only", "rows": len(df), "tf_share%": {t: round(df[t].mean() * 100, 2) for t in F}}
pd.set_option("display.width", 260); pd.set_option("display.max_columns", 30)
T = pd.DataFrame([stat(df[df.n_tf == k], f"{k} TF") for k in range(5)]); out["by_count"] = T.to_dict("records"); print("\n=== by number of TFs with P89 (same session)"); print(T.to_string(index=False))
T = pd.DataFrame([stat(x, cb) for cb, x in df.groupby("combo") if len(x) >= 200]).sort_values("n", ascending=False)
out["by_combo"] = T.to_dict("records"); print("\n=== by TF combination (n >= 200)"); print(T.to_string(index=False))
d1 = df[df["1D"]]
T = pd.DataFrame([stat(d1[d1.n_tf == k], f"1D + {k - 1} lower") for k in range(1, 5)]); out["1D_plus_lower"] = T.to_dict("records"); print("\n=== 1D P89 + number of lower TFs"); print(T.to_string(index=False))
rows = []
for zn, x in df.groupby("zone"):
    rows += [stat(x[x.n_tf == k], f"{zn} · {k} TF") for k in range(5)] + [stat(x[x["1D"] & (x.n_tf >= 3)], f"{zn} · 1D + ≥2 lower")]
T = pd.DataFrame(rows); out["by_zone"] = T.to_dict("records"); print("\n=== in zone vs outside"); print(T.to_string(index=False))
json.dump(out, open(f"{H}/MTF4_P89.json", "w"), indent=1, default=str)
print(out["tf_share%"])
