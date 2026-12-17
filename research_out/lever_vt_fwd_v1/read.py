"""LEVER_VT_FWD_V1 — forward read of LEVER_VT_V1 (sealed 2026-12-18). usage: read.py <seal16> [interim|final]
Period: sessions after 2026-12-18 up to the read date. Data at read time: SPY closes from the app DB (read-only), 13-week T-bill from
/Volumes/QUANT_RESEARCH/source_data/treasury/tbill_13w_daily.parquet (refresh the Treasury CSVs first, with the user's OK).
Price-only on both sides (dividends are left out of SPY and of the strategy alike; the strategy holds ~1.1-1.2× SPY on average,
so this is a small bias against it).
  H1: w = min(1.5, 16 % / rv20), rv20 = std of SPY daily price returns over 20 sessions ending t−2 × √252; cash at T-bill, leverage
      at T-bill + 1 %; 2 bp × |Δw|.     H2: same with target 20 %.
  Final verdict (each H): CONFIRMED when CAGR ≥ SPY CAGR − 1.0 %/yr AND, if SPY's maxDD in the period ≤ −10 %, the strategy's maxDD
  is at least 3 pp smaller; if SPY's maxDD > −10 % (a calm period), CAGR ≥ SPY CAGR − 0.5 instead. Else NOT_CONFIRMED.
  Interim (2027-12-20): descriptive only. RA_DRY=1 → FWD_START overridable (code check on past data, no verdict)."""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
MODE = sys.argv[2] if len(sys.argv) > 2 else "interim"
import numpy as np, pandas as pd, duckdb  # noqa: E401
DRY = os.environ.get("RA_DRY") == "1"
START = os.environ.get("FWD_START", "2026-12-18") if DRY else "2026-12-18"
con = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
s = con.execute("select cast(date as varchar)[:10] d, any_value(close) c from bars where ticker='SPY' group by 1 order by 1").fetchdf().set_index("d").c.astype(float)
con.close()
r = s.pct_change().fillna(0.0)
tb = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/treasury/tbill_13w_daily.parquet").set_index("d").y13
y = tb.reindex(tb.index.union(r.index)).sort_index().ffill().reindex(r.index)
rf = ((1 + y.fillna(y.dropna().iloc[-1]) / 100) ** (1 / 252) - 1).to_numpy()
rr = r.to_numpy(); d = r.index.to_numpy()
vol = pd.Series(rr).rolling(20).std().to_numpy() * np.sqrt(252); v2 = np.full(len(vol), np.nan); v2[2:] = vol[:-2]
def run(target, cap=1.5):
    w = np.where(np.isfinite(v2), np.minimum(cap, target / v2), 1.0); ret = np.empty(len(rr)); prev = w[0]
    for i in range(len(rr)):
        wi = w[i]; fin = -(wi - 1) * (rf[i] + 0.01 / 252) if wi > 1 else (1 - wi) * rf[i]
        drift = prev * (1 + rr[i - 1]) / (1 + prev * rr[i - 1]) if i else wi
        ret[i] = wi * rr[i] + fin - 0.0002 * abs(wi - drift); prev = wi
    return ret, w
def stats(x):
    m = d > START; z = x[m]; e = np.cumprod(1 + z); yrs = max(m.sum(), 1) / 252
    return {"days": int(m.sum()), "cagr": round(100 * (e[-1] ** (1 / yrs) - 1), 2), "total": round(100 * (e[-1] - 1), 2),
            "maxdd": round(100 * float((e / np.maximum.accumulate(e) - 1).min()), 1)}
RES = {"name": "LEVER_VT_FWD_V1", "seal": SEAL, "mode": MODE, "dry": DRY, "start": START, "end": str(d[-1]), "SPY": stats(rr)}
for hk, tgt in (("H1", 0.16), ("H2", 0.20)):
    ret, w = run(tgt); o = stats(ret); o["avg_weight"] = round(float(w[d > START].mean()), 3); o["excess_cagr"] = round(o["cagr"] - RES["SPY"]["cagr"], 2)
    calm = RES["SPY"]["maxdd"] > -10
    ok = (o["cagr"] >= RES["SPY"]["cagr"] - 0.5) if calm else (o["cagr"] >= RES["SPY"]["cagr"] - 1.0 and o["maxdd"] >= RES["SPY"]["maxdd"] + 3)
    o["verdict"] = ("CONFIRMED" if ok else "NOT_CONFIRMED") if (MODE == "final" and not DRY) else "descriptive"
    RES[hk] = o
print(json.dumps(RES, indent=1))
if not DRY:
    json.dump(RES, open(f"{H}/READ_{MODE}_{str(d[-1])}.json", "w"), indent=1)
