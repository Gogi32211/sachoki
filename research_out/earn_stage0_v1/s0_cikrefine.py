"""EARN stage 0 · step 1b — canonical ticker–CIK intervals (no prices, no outcomes).
Rebuilds security_master keyed by (db, series) from the cached lookups (step 1 merged same-named hist / prod series), then:
  · HIGH / MEDIUM (one CIK at every found lookup): one interval [first, last]
  · SPLIT: for every adjacent pair of lookups with different CIKs, bisect the calendar (Massive ?date=) until the change is
    bracketed within 5 days → intervals with valid_from / valid_to
  · NONE: quarterly probes; each found CIK holds from its probe to the midpoint of the neighbouring probes
Output: data/security_master.parquet (rebuilt) + data/cik_intervals.parquet (db, series, sym, cik, valid_from, valid_to, how)."""
import os, time, concurrent.futures as cf
import numpy as np, pandas as pd, requests
H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/data"
for ln in open("/Users/sachoki/Desktop/sachoki-desktop/backend/.env"):
    if ln.startswith("MASSIVE_API_KEY="): KEY = ln.split("=", 1)[1].strip().strip('"')
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = requests.Session(); CACHE = {}
L0 = pd.read_parquet(f"{OUT}/cik_lookups.parquet")
for r in L0.itertuples(): CACHE[(r.sym, r.date)] = r.cik if isinstance(r.cik, str) and r.cik else None


def cik_at(sym, d):
    if (sym, d) in CACHE: return CACHE[(sym, d)]
    for k in range(4):
        try:
            r = S_.get(f"https://api.massive.com/v3/reference/tickers/{sym}", params={"date": d, "apiKey": KEY}, timeout=30)
            v = None if r.status_code == 404 else ((r.json().get("results") or {}).get("cik") or None); CACHE[(sym, d)] = v; return v
        except Exception: time.sleep(2 ** k)
    return None


import duckdb
hs = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute(
    "SELECT ticker series, min(CAST(date AS VARCHAR)[:10]) AS d_first, max(CAST(date AS VARCHAR)[:10]) AS d_last FROM bars WHERE universe <> 'index' GROUP BY 1").fetchdf()
sym = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist.parquet", columns=["ticker", "sym"]).drop_duplicates("ticker").set_index("ticker").sym
hs["sym"] = hs.series.map(sym).fillna(hs.series.str.split("~").str[0]); hs["db"] = "hist"
ps = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True).execute(
    "SELECT ticker series, min(CAST(date AS VARCHAR)[:10]) AS d_first, max(CAST(date AS VARCHAR)[:10]) AS d_last FROM bars WHERE universe <> 'index' AND date >= '2022-01-01' GROUP BY 1").fetchdf()
ps["sym"] = ps.series; ps["db"] = "prod"; S = pd.concat([hs, ps], ignore_index=True)
fmt = lambda t: str(pd.Timestamp(t).date())


def probes(r):
    d1 = fmt(min(pd.Timestamp(r.d_first) + pd.Timedelta(days=5), pd.Timestamp(r.d_last)))
    dm = fmt(pd.Timestamp(r.d_first) + (pd.Timestamp(r.d_last) - pd.Timestamp(r.d_first)) / 2)
    return [d1, dm, r.d_last]


def bisect(sym, da, ca, db_, cb):
    a, b = pd.Timestamp(da), pd.Timestamp(db_)
    while (b - a).days > 5:
        m = a + (b - a) / 2; cm = cik_at(sym, fmt(m))
        if cm == ca: a = m
        elif cm == cb: b = m
        else: return fmt(a + (b - a) / 2), "bisect_third_cik"
    return fmt(a + (b - a) / 2), "bisect"


def intervals(r):
    p = probes(r); c = [cik_at(r.sym, d) for d in p]; found = [(d, x) for d, x in zip(p, c) if x]
    cs = {x for _, x in found}
    if len(cs) == 1:
        conf = "HIGH" if len(found) == 3 else "MEDIUM"; return conf, [(found[0][1], r.d_first, r.d_last, conf.lower())]
    if not found:
        q = [fmt(x) for x in pd.date_range(r.d_first, r.d_last, freq="QS")] or [r.d_first]
        found = [(d, cik_at(r.sym, d)) for d in q]; found = [(d, x) for d, x in found if x]
        if not found: return "NONE", []
        conf = "PROBED"
    else: conf = "SPLIT"
    out = []; cur_c, cur_from = found[0][1], r.d_first
    for (d0, c0), (d1, c1) in zip(found[:-1], found[1:]):
        if c1 != c0:
            cut, how = bisect(r.sym, d0, c0, d1, c1) if conf == "SPLIT" else (fmt(pd.Timestamp(d0) + (pd.Timestamp(d1) - pd.Timestamp(d0)) / 2), "probe_mid")
            out.append((cur_c, cur_from, cut, how)); cur_c, cur_from = c1, fmt(pd.Timestamp(cut) + pd.Timedelta(days=1))
    out.append((cur_c, cur_from, r.d_last, conf.lower())); return conf, out


res = {}
with cf.ThreadPoolExecutor(10) as ex:
    for i, (k, v) in enumerate(zip(S.index, ex.map(intervals, S.itertuples()))):
        res[k] = v
        if (i + 1) % 3000 == 0: log("series", i + 1)
S["mapping_confidence"] = [res[k][0] for k in S.index]; S["n_intervals"] = [len(res[k][1]) for k in S.index]
meta = L0.sort_values("date").groupby("sym").last()[["name", "composite_figi", "share_class_figi", "type", "primary_exchange"]]
S = S.join(meta, on="sym"); S["mapping_source"] = "massive_v3_reference_pit"
S.rename(columns={"d_first": "first", "d_last": "last"}).to_parquet(f"{OUT}/security_master.parquet", index=False)
I = pd.DataFrame([(S.db[k], S.series[k], S.sym[k], c, a, b, how) for k in S.index for c, a, b, how in res[k][1]],
                 columns=["db", "series", "sym", "cik", "valid_from", "valid_to", "how"])
I.to_parquet(f"{OUT}/cik_intervals.parquet", index=False)
log("confidence", S.groupby(["db", "mapping_confidence"]).size().to_dict(), "intervals", len(I), "distinct CIKs", I.cik.nunique())
