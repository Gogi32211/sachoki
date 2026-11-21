"""M1_SPIKE_MAP_V1 — tables from data/events*.parquet (descriptive). usage: analyze.py [--sample]"""
import os, sys, json, glob
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); tag = "_sample" if "--sample" in sys.argv else ""
DAILY = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
B = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m/B"
E = pd.read_parquet(f"{H}/data/events{tag}.parquet")
E = E[np.isfinite(E.ex_eod)].copy()
E["tier"] = pd.cut(E.mult, [20, 50, 100, 1e12], right=False, labels=["20-50×", "50-100×", "100×+"])
E["tod"] = pd.cut(E.slot, [-1, 0, 29, 119, 269, 359, 389], labels=["09:30 open min", "09:31-10:00", "10:00-11:30", "11:30-14:00", "14:00-15:30", "15:30-16:00"])
E["dirn"] = E["dir"].map({1.0: "green", -1.0: "red", 0.0: "doji"})
E["rng"] = pd.cut(E.rng_rel.replace(np.inf, 1e9), [-1, 1, 5, 20, 1e12], labels=["quiet print (<1× usual range)", "1-5×", "5-20×", "20×+ range"])
E["band"] = pd.cut(E.c, [0, 21, 89, 1e9], labels=["<$21", "$21-89", "≥$89"])
E["with_run"] = np.where(~np.isfinite(E.pre30), "n/a", np.where(np.sign(E.pre30) == E["dir"], "with prior 30m move", "against prior 30m move"))
E["share"] = pd.cut(E.share_day, [0, 2, 5, 10, 1e9], labels=["<2% of day vol", "2-5%", "5-10%", "10%+"])
for c in ("5", "15", "60", "eod"):
    E[f"cont_{c}"] = E[f"ex_{c}"] * E["dir"]
E["eaten"] = E.eaten60.astype(float) * 100


def tbl(df, by):
    rows = []
    for k, g in df.groupby(by, observed=True):
        dm = g.groupby("d")
        r = {"group": str(k), "n": len(g), "days": g.d.nunique()}
        for c in ("5", "15", "60", "eod"):
            x = g[f"cont_{c}"].dropna()
            dmean = x.groupby(g.loc[x.index, "d"]).mean()
            r[f"cont{c}"] = round(x.mean(), 3); r[f"t{c}"] = round(dmean.mean() / (dmean.std() / np.sqrt(len(dmean))), 1) if len(dmean) > 5 else None
        r["med_cont60"] = round(g.cont_60.median(), 3); r["eaten60%"] = round(g.eaten.mean(), 1)
        rows.append(r)
    return pd.DataFrame(rows)


out = {"n_events": len(E), "tickers": int(E.sym.nunique()), "days": int(E.d.nunique()), "intraday": {}, "daily": {}}
md = [f"# M1_SPIKE_MAP_V1 — descriptive (no edge claim) · {len(E):,} events · {E.sym.nunique():,} tickers · {E.d.nunique():,} days 2022-26", "",
      "cont = return in the spike minute's direction, minus the same (day, minute) mean of all liquid tickers, %; t = by-day t-stat; eaten60 = price ran through the spike candle's far end within 60 min", ""]
for by in ("dirn", "tier", "tod", "rng", "share", "with_run", "band", ["dirn", "tier"], ["dirn", "tod"], ["dirn", "rng"]):
    T = tbl(E, by); name = by if isinstance(by, str) else "×".join(by); out["intraday"][name] = T.to_dict("records")
    md += [f"## intraday by {name}", T.to_markdown(index=False), ""]

# ---------------- daily
import duckdb
D = duckdb.connect().execute(f"select ticker, sym, d, open, close, avg_vol_20d, rsi_14 from read_parquet('{DAILY}') where d >= '2021-09-01' order by ticker, d").df()
g = D.groupby("ticker", sort=False)
ent = g.open.shift(-1)
for h in (1, 5, 20):
    D[f"r{h}"] = (g.close.shift(-h) / ent - 1) * 100
D["dret"] = (D.close / g.close.shift(1) - 1) * 100
D["sma50"] = g.close.transform(lambda s: s.rolling(50, min_periods=40).mean())
D = D[D.d >= "2022-01-03"].copy()
D["elig"] = (D.close >= 5) & (D.close * D.avg_vol_20d >= 5e6)
for h in (1, 5, 20):
    m = D.elig & np.isfinite(D[f"r{h}"]); mu = D[m].groupby("d")[f"r{h}"].mean()
    D[f"M{h}"] = D[f"r{h}"] - D.d.map(mu)
scanned = set(os.listdir(B)) if not tag else set(E.sym.unique())
D = D[D.elig & D.sym.isin(scanned)].copy()
top = E.sort_values("mult").groupby(["sym", "d"]).tail(1).set_index(["sym", "d"])
agg = E.groupby(["sym", "d"]).agg(n_spk=("mult", "size"), share_sum=("share_day", "sum"))
S = top[["mult", "dirn", "tod", "rng", "tier"]].join(agg)
D = D.join(S, on=["sym", "d"])
D["spike_day"] = np.where(D.mult.notna(), "spike day", "no ≥20× spike")
D["ctx_trend"] = np.where(D.close > D.sma50, "close > SMA50", "close < SMA50")
D["ctx_day"] = np.where(D.dret >= 0, "up day", "down day")
D["ctx_rsi"] = pd.cut(D.rsi_14, [0, 30, 45, 55, 70, 101], labels=["RSI<30", "30-45", "45-55", "55-70", "70+"])
D["n_spk_b"] = pd.cut(D.n_spk, [0, 1, 3, 1e9], labels=["1 spike", "2-3", "4+"])


def dtbl(df, by):
    rows = []
    for k, x in df.groupby(by, observed=True):
        r = {"group": str(k), "n": len(x), "tickers": x.ticker.nunique()}
        for h in (1, 5, 20):
            y = x[f"M{h}"].dropna(); dm = y.groupby(x.loc[y.index, "d"]).mean()
            r[f"M{h}"] = round(y.mean(), 3); r[f"t{h}"] = round(dm.mean() / (dm.std() / np.sqrt(len(dm))), 1) if len(dm) > 5 else None
        r["raw20"] = round(x.r20.mean(), 2); r["med_raw20"] = round(x.r20.median(), 2); r["up20%"] = round((x.r20 > 0).mean() * 100, 1)
        rows.append(r)
    return pd.DataFrame(rows)


md += ["# daily — entry next open; M = raw − same-day mean of all eligible stocks (close ≥ $5, $vol ≥ $5M); t by day", ""]
SP = D[D.spike_day == "spike day"]
for by, df in (("spike_day", D), ("tier", SP), ("dirn", SP), ("tod", SP), ("rng", SP), ("n_spk_b", SP), ("ctx_day", SP), ("ctx_trend", SP), ("ctx_rsi", SP),
               (["ctx_day", "dirn"], SP), (["ctx_trend", "ctx_day"], SP), (["ctx_trend", "ctx_day"], D[D.spike_day != "spike day"])):
    T = dtbl(df, by); name = (by if isinstance(by, str) else "×".join(by)) + ("" if df is not D[D.spike_day != "spike day"] else "")
    if df is not SP and by != "spike_day":
        name += " (NO-spike days, control)"
    out["daily"][name] = T.to_dict("records"); md += [f"## daily by {name}", T.to_markdown(index=False), ""]
json.dump(out, open(f"{H}/RESULT{tag}.json", "w"), indent=1, default=str, ensure_ascii=False)
open(f"{H}/RESULT{tag}.md", "w").write("\n".join(md)); print("\n".join(md)[:6000])
