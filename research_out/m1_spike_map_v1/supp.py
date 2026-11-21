"""M1_SPIKE_MAP_V1 supplement — day-equal-weighted + ATR-matched daily contrast (spike day vs no-spike day). descriptive."""
import os, numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__))
DAILY = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
B = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m/B"
E = pd.read_parquet(f"{H}/data/events.parquet", columns=["sym", "d", "mult", "dir", "ex_eod"])
E = E[np.isfinite(E.ex_eod)]
S = E.groupby(["sym", "d"]).agg(mult=("mult", "max"), n=("mult", "size"))
D = duckdb.connect().execute(f"select ticker, sym, d, open, close, avg_vol_20d, atr_14, rsi_14 from read_parquet('{DAILY}') where d >= '2021-09-01' order by ticker, d").df()
g = D.groupby("ticker", sort=False); ent = g.open.shift(-1)
for h in (1, 5, 20): D[f"r{h}"] = (g.close.shift(-h) / ent - 1) * 100
D["dret"] = (D.close / g.close.shift(1) - 1) * 100
D["sma50"] = g.close.transform(lambda s: s.rolling(50, min_periods=40).mean())
D = D[D.d >= "2022-01-03"].copy()
D["elig"] = (D.close >= 5) & (D.close * D.avg_vol_20d >= 5e6)
D["atrp"] = D.atr_14 / D.close * 100
D = D[D.elig & D.sym.isin(set(os.listdir(B)))].copy()
D["d"] = pd.to_datetime(D.d); S = S.reset_index(); S["d"] = pd.to_datetime(S.d)
D = D.merge(S, on=["sym", "d"], how="left")
D["spk"] = D.mult.notna()
D["aq"] = D.groupby("d").atrp.transform(lambda x: pd.qcut(x.rank(method="first"), 5, labels=False))
# excess vs same day × ATR quintile cell (matched opportunity set)
for h in (1, 5, 20):
    D[f"A{h}"] = D[f"r{h}"] - D.groupby(["d", "aq"])[f"r{h}"].transform("mean")
D["trend"] = np.where(D.close > D.sma50, ">SMA50", "<SMA50"); D["day"] = np.where(D.dret >= 0, "up", "down")
D["tier"] = pd.cut(D.mult, [20, 50, 100, 1e12], right=False, labels=["20-50x", "50-100x", "100x+"])
rows = []
def add(name, m):
    x = D[m]; r = {"group": name, "n": int(m.sum()), "days": x.d.nunique(), "tickers": x.ticker.nunique(), "spk_share_ATRq5%": round((x.aq == 4).mean() * 100, 1)}
    for h in (1, 5, 20):
        dm = x.groupby("d")[f"A{h}"].mean().dropna()
        r[f"A{h}_daymean"] = round(dm.mean(), 3); r[f"t{h}"] = round(dm.mean() / dm.std() * np.sqrt(len(dm)), 1)
    r["A20_median"] = round(x.A20.median(), 2)
    yr = x.groupby(x.d.dt.year).A20.mean().round(2).to_dict(); r["A20_by_year"] = yr
    rows.append(r)
add("spike day", D.spk); add("no spike", ~D.spk)
for t in ["20-50x", "50-100x", "100x+"]: add(f"spike {t}", D.tier == t)
for tr in (">SMA50", "<SMA50"):
    for dy in ("up", "down"):
        add(f"spike {tr} {dy}", D.spk & (D.trend == tr) & (D.day == dy)); add(f"NO spike {tr} {dy}", ~D.spk & (D.trend == tr) & (D.day == dy))
T = pd.DataFrame(rows); pd.set_option("display.width", 250); pd.set_option("display.max_colwidth", 80)
print(T.drop(columns="A20_by_year").to_markdown(index=False)); print()
for r in rows[:2]: print(r["group"], r["A20_by_year"])
T.to_json(f"{H}/RESULT_supp.json", orient="records", indent=1)
open(f"{H}/RESULT_supp.md", "w").write("# daily, ATR-matched (excess vs same day × ATR-quintile mean), day-equal-weighted\n\n" + T.drop(columns="A20_by_year").to_markdown(index=False) + "\n")
