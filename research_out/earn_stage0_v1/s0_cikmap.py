"""EARN stage 0 · step 1 — point-in-time security master: every series of the 20-year DB (hist, ≤2021) and the production DB (2022+)
→ Massive /v3/reference/tickers/{sym}?date=… at the series' first+5, middle and last bar dates. No prices, no outcomes.
Output: data/security_master.parquet (one row per series) + data/cik_lookups.parquet (one row per lookup)."""
import os, json, time, concurrent.futures as cf
import numpy as np, pandas as pd, duckdb, requests
H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/data"; os.makedirs(OUT, exist_ok=True)
for ln in open("/Users/sachoki/Desktop/sachoki-desktop/backend/.env"):
    if ln.startswith("MASSIVE_API_KEY="): KEY = ln.split("=", 1)[1].strip().strip('"')
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
hs = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute(
    "SELECT ticker series, min(CAST(date AS VARCHAR)[:10]) AS d_first, max(CAST(date AS VARCHAR)[:10]) AS d_last FROM bars WHERE universe <> 'index' GROUP BY 1").fetchdf().rename(columns={"d_first": "first", "d_last": "last"})
sym = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist.parquet", columns=["ticker", "sym"]).drop_duplicates("ticker").set_index("ticker").sym
hs["sym"] = hs.series.map(sym).fillna(hs.series.str.split("~").str[0]); hs["db"] = "hist"
ps = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True).execute(
    "SELECT ticker series, min(CAST(date AS VARCHAR)[:10]) AS d_first, max(CAST(date AS VARCHAR)[:10]) AS d_last FROM bars WHERE universe <> 'index' AND date >= '2022-01-01' GROUP BY 1").fetchdf().rename(columns={"d_first": "first", "d_last": "last"})
ps["sym"] = ps.series; ps["db"] = "prod"
S = pd.concat([hs, ps], ignore_index=True); log("series", S.db.value_counts().to_dict())
def mid(a, b): return str((pd.Timestamp(a) + (pd.Timestamp(b) - pd.Timestamp(a)) / 2).date())
Q = []
for r in S.itertuples():
    d1 = str(min(pd.Timestamp(r.first) + pd.Timedelta(days=5), pd.Timestamp(r.last)).date())
    for tag, d in (("first", d1), ("mid", mid(r.first, r.last)), ("last", r.last)): Q.append((r.db, r.series, r.sym, tag, d))
Q = pd.DataFrame(Q, columns=["db", "series", "sym", "tag", "date"]).drop_duplicates(["sym", "date"], keep="first")
cache_p = f"{OUT}/cik_lookups.parquet"; done = pd.read_parquet(cache_p) if os.path.exists(cache_p) else pd.DataFrame(columns=["sym", "date"])
todo = Q.merge(done[["sym", "date"]], how="left", indicator=True).query("_merge == 'left_only'")[["sym", "date"]].values.tolist(); log("lookups todo", len(todo), "cached", len(done))
s = requests.Session(); FIELDS = ("ticker", "name", "cik", "composite_figi", "share_class_figi", "type", "primary_exchange", "active", "delisted_utc", "list_date", "market")
def get(sd):
    sy, d = sd
    for k in range(4):
        try:
            r = s.get(f"https://api.massive.com/v3/reference/tickers/{sy}", params={"date": d, "apiKey": KEY}, timeout=30)
            if r.status_code == 404: return {"sym": sy, "date": d, "status": "NOT_FOUND"}
            j = r.json(); res = j.get("results") or {}
            return {"sym": sy, "date": d, "status": j.get("status", str(r.status_code)), **{f: res.get(f) for f in FIELDS}}
        except Exception as e:
            time.sleep(2 ** k); err = str(e)
    return {"sym": sy, "date": d, "status": f"ERR {err[:80]}"}
rows = []
with cf.ThreadPoolExecutor(12) as ex:
    for i, r in enumerate(ex.map(get, todo)):
        rows.append(r)
        if (i + 1) % 2000 == 0:
            done = pd.concat([done, pd.DataFrame(rows)], ignore_index=True); done.to_parquet(cache_p, index=False); rows = []; log("lookups", i + 1)
done = pd.concat([done, pd.DataFrame(rows)], ignore_index=True).astype({"active": "object", "delisted_utc": "object"}); done.to_parquet(cache_p, index=False)
L = Q.merge(done, on=["sym", "date"], how="left")
meta = L[L.tag == "last"].set_index("series")[["name", "composite_figi", "share_class_figi", "type", "primary_exchange", "active", "delisted_utc", "status"]]
def conf(r):
    v = [x for x in (r.get("cik_first"), r.get("cik_mid"), r.get("cik_last")) if isinstance(x, str) and x]
    if not v: return "NONE"
    return "HIGH" if len(v) == 3 and len(set(v)) == 1 else ("MEDIUM" if len(set(v)) == 1 else "SPLIT")
M = S.merge(L.pivot_table(index="series", columns="tag", values="cik", aggfunc="first").add_prefix("cik_").reset_index(), on="series", how="left").join(meta, on="series")
M["mapping_confidence"] = M.apply(conf, axis=1); M["mapping_source"] = "massive_v3_reference_pit"
M.to_parquet(f"{OUT}/security_master.parquet", index=False)
log("mapping confidence", M.groupby(["db", "mapping_confidence"]).size().to_dict())
