"""RISK_TIMING_V1 — literature-fixed SPY exposure rules vs buy-and-hold, 2004-21 halves + 2022-26 holdout (spec.json).
usage: backend/.venv/bin/python research_out/risk_timing_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import numpy as np, pandas as pd, duckdb

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; K = SPEC["tests"]["k"]
HDB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"
PDB = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb"
HIST = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist.parquet"

q = "SELECT CAST(date AS VARCHAR)[:10] d, any_value(close) c FROM bars WHERE ticker='SPY' GROUP BY 1 ORDER BY 1"
s1 = duckdb.connect(HDB, read_only=True).execute(q).fetchdf(); s2 = duckdb.connect(PDB, read_only=True).execute(q).fetchdf()
spy = pd.concat([s1[s1.d <= "2021-12-31"], s2[s2.d >= "2022-01-03"]]).set_index("d").c.astype(float); log("spy", spy.index[0], spy.index[-1], len(spy))

# breadth: share of stocks (close >= 5, >= 200 bars) above their own SMA200; hist bars to 2021-12-31, production after
con = duckdb.connect(); con.execute(f"ATTACH '{PDB}' AS p (READ_ONLY)")
BR = con.execute(f"""
WITH h AS (SELECT ticker, d, close FROM read_parquet('{HIST}') WHERE d <= '2021-12-31'),
     pr AS (SELECT ticker, CAST(date AS VARCHAR)[:10] d, any_value(close) AS close FROM p.bars
            WHERE universe <> 'index' AND date >= DATE '2022-01-01' GROUP BY 1, 2),
     u AS (SELECT * FROM h UNION ALL SELECT * FROM pr),
     w AS (SELECT d, close, avg(close) OVER (PARTITION BY ticker ORDER BY d ROWS 199 PRECEDING) sma,
                  row_number() OVER (PARTITION BY ticker ORDER BY d) rn FROM u)
SELECT d, avg(CASE WHEN close > sma THEN 1.0 ELSE 0.0 END) br, count(*) n FROM w WHERE rn >= 200 AND close >= 5 GROUP BY d ORDER BY d""").fetchdf()
breadth = BR.set_index("d").br.reindex(spy.index); log("breadth rows", len(BR), "median n", int(BR.n.median()))

c = spy; r = c.pct_change().fillna(0.0)
sig = {}
sig["R1_sma200"] = (c > c.rolling(200).mean()).astype(float).where(c.rolling(200).count() == 200)
sig["R2_ema200"] = (c > c.ewm(span=200, adjust=False).mean()).astype(float).where(np.arange(len(c)) >= 199)
mon = pd.Series(c.index.str[:7], index=c.index); last = mon != mon.shift(-1)
me = c[last]; f10 = (me > me.rolling(10).mean()).astype(float).where(me.rolling(10).count() == 10)
sig["R3_faber10m"] = f10.reindex(c.index).ffill()
sig["R4_breadth"] = (breadth > 0.5).astype(float).where(breadth.notna())
vol = r.rolling(20).std() * np.sqrt(252); sig["R5_voltarget"] = np.minimum(1.0, 0.15 / vol).where(vol > 0)
undefined = {k: int(v.isna().sum()) for k, v in sig.items()}


def run_rule(s):
    e = s.fillna(1.0).shift(2).fillna(1.0)                     # signal at close t → exposure from the close of t+1 → earns r[t+2]
    cost = e.diff().abs().fillna(0.0) * 0.0005
    return e * r - cost, e


def stats(x, e=None):
    v = (1 + x).cumprod(); n = len(x); out = {"cagr": round(float((v.iloc[-1] ** (252 / n) - 1) * 100), 2),
                                            "max_dd": round(float((v / v.cummax() - 1).min() * 100), 2),
                                            "sharpe": round(float(x.mean() / x.std() * np.sqrt(252)), 3)}
    out["calmar"] = round(out["cagr"] / abs(out["max_dd"]), 3) if out["max_dd"] < 0 else None
    if e is not None:
        out["time_in_market"] = round(float(e.mean()), 3); out["switches_per_year"] = round(float((e.diff().abs() > 0.5).sum() / (n / 252)), 2)
    return out


def sl(x, w): return x[(x.index >= W[w][0]) & (x.index <= W[w][1])]


rng = np.random.default_rng(20261114)


def boot_bound(xr, xb, nb=5000, mb=20):
    n = len(xr); a = np.c_[xr.to_numpy(), xb.to_numpy()]; out = np.empty(nb)
    for b in range(nb):
        idx = np.empty(n, np.int64); i = 0
        while i < n:
            st = rng.integers(n); L = rng.geometric(1 / mb); k = min(L, n - i)
            idx[i:i + k] = (st + np.arange(k)) % n; i += k
        z = a[idx]; out[b] = z[:, 0].mean() / z[:, 0].std() * np.sqrt(252) - z[:, 1].mean() / z[:, 1].std() * np.sqrt(252)
    return float(np.percentile(out, 100 * 0.05 / K)), float(np.percentile(out, 5))


OUT = {"seal": SEAL, "undefined_signal_days_set_to_1": undefined, "rules": {}}
bh = {w: stats(sl(r, w)) for w in W}; OUT["buy_hold"] = bh; log("buy-hold", bh)
for name, s in sig.items():
    x, e = run_rule(s); rec = {w: stats(sl(x, w), sl(e, w)) for w in W}
    lo, lo95 = boot_bound(sl(x, "FULL"), sl(r, "FULL")); rec["full_sharpe_diff_bound_corr"] = round(lo, 3); rec["full_sharpe_diff_bound_95"] = round(lo95, 3)
    yy = pd.DataFrame({"rule": x, "bh": r}); yy = yy.groupby(yy.index.str[:4]).apply(lambda g: pd.Series({"rule": (1 + g.rule).prod() - 1, "bh": (1 + g.bh).prod() - 1})) * 100
    rec["years"] = {y: [round(float(a), 1), round(float(b), 1)] for y, (a, b) in yy.iterrows()}
    ok = all(rec[w]["sharpe"] > bh[w]["sharpe"] for w in ("A", "B", "HOLDOUT")) and lo > 0
    rec["verdict"] = "PASS" if ok else "FAIL"; OUT["rules"][name] = rec
    log(name, rec["verdict"], {w: (rec[w]["sharpe"], rec[w]["cagr"], rec[w]["max_dd"]) for w in W}, "bound", lo)
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1)
