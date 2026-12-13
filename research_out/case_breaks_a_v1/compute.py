"""CASE_BREAKS_A_V1 — build break events on A-tickers (AMD excluded) and read the 6 pre-registered hypotheses (PREREG.md)."""
import sys, json, time, logging
import numpy as np, pandas as pd, duckdb
logging.disable(logging.WARNING)
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from ai_journal.structure import tl_lines, box_causal
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; OUT = f"{ROOT}/research_out/case_breaks_a_v1"
LIMIT = int(sys.argv[1]) if len(sys.argv) > 1 else 0

db = duckdb.connect(f"{ROOT}/data/studio_analytics.duckdb", read_only=True)
B = db.execute("""select ticker, date, any_value("open") o, any_value("high") h, any_value("low") l, any_value("close") c, any_value("volume") v
                  from bars where ticker like 'A%' and ticker <> 'AMD' and universe <> 'index' group by ticker, date order by ticker, date""").df()
spy = db.execute("""select date, any_value("close") c from bars where ticker='SPY' group by date order by date""").df()
SPY = dict(zip(spy.date.astype(str).str[:10], spy.c))
EV = duckdb.connect().execute(f"select ticker, date, ev_n from '{ROOT}/data/evidence.parquet' where ticker like 'A%'").df()
EV = {(t, d[:10]): e for t, d, e in zip(EV.ticker, EV.date, EV.ev_n)}
ER = {}
for f in ("/Volumes/QUANT_RESEARCH/source_data/studio/earnings_dates.json", "/Volumes/QUANT_RESEARCH/source_data/hist_1d/earnings_dates_hist.json"):
    for t, ds in json.load(open(f)).items():
        if t.startswith("A"): ER.setdefault(t, set()).update(ds if isinstance(ds, list) else [])

rows = []; t0 = time.time(); tickers = B.ticker.unique()
if LIMIT: tickers = tickers[:LIMIT]
for k, tk in enumerate(tickers):
    G = B[B.ticker == tk]
    if len(G) < 260: continue
    h, l, c, o = (G[x].to_numpy(float) for x in ("h", "l", "c", "o")); v = G.v.to_numpy(float); D = G.date.astype(str).str[:10].to_numpy(); n = len(c)
    if np.nanmax(pd.Series(c * v).rolling(20).mean().to_numpy()) < 3e6: continue
    pc = np.r_[c[0], c[:-1]]; tr = np.maximum(h - l, np.maximum(abs(h - pc), abs(l - pc)))
    a = pd.Series(tr).ewm(alpha=1 / 14, adjust=False, min_periods=14).mean().to_numpy()
    av = pd.Series(v).rolling(20).mean().to_numpy(); dv = pd.Series(c * v).rolling(20).mean().to_numpy()
    e50 = pd.Series(c).ewm(span=50, adjust=False).mean().to_numpy(); e200 = pd.Series(c).ewm(span=200, adjust=False).mean().to_numpy()
    try:
        segs, _ = tl_lines(list(range(n)), h, l, c); bases, exits = box_causal(h, l, c, a)
    except Exception as ex:
        print("skip", tk, ex); continue
    tl = {}
    for sg in segs:
        if sg["side"] == "upper" and sg["broke"]:
            t1 = sg["points"][1]["time"]; p0 = sg["points"][0]["time"]; v0 = sg["points"][0]["value"]; v1 = sg["points"][1]["value"]
            tl.setdefault(t1, (p0, v0, (v0 - v1) / max(t1 - p0, 1)))
    drawn = {int(x["i"]) for x in exits if x["dir"] == "up"}
    bx = {int(b["exit"][0]): b["rep"]["ceil"] for b in bases if b.get("exit") and b["exit"][1] == "up" and int(b["exit"][0]) in drawn}
    er = ER.get(tk, set())
    for t in sorted(set(tl) | set(bx)):
        if D[t] < "2022-01-03" or t < 200 or not (c[t] >= 8 and dv[t] >= 3e6): continue
        if t in tl:
            p0, v0, s = tl[t]; level = lambda j, p0=p0, v0=v0, s=s: v0 - s * (j - p0); kind = "TL"
        else:
            ce = bx[t]; level = lambda j, ce=ce: ce; kind = "BOX"
        st = "pending"
        for j in range(t + 1, min(t + 20, n - 1) + 1):
            lj = level(j)
            if c[j] < lj - 0.5 * a[j]: st = "FAIL"; break
            if j >= t + 2 and l[j] <= lj + 0.25 * a[j] and c[j] > lj: st = "RETEST"; break
        else:
            if t + 20 <= n - 1: st = "NONE"
        def fr(kk):
            if t + kk > n - 1: return np.nan, np.nan
            s0, s1 = SPY.get(D[t]), SPY.get(D[t + kk]); r = (c[t + kk] / c[t] - 1) * 100
            return r, (r - (s1 / s0 - 1) * 100) if (s0 and s1) else np.nan
        r20, r20x = fr(20); r60, r60x = fr(60)
        rets = c[t - 5:t] / c[t - 6:t - 1] - 1
        evs = [EV.get((tk, D[j])) for j in range(t - 5, t + 1)]; evs = [e for e in evs if e is not None]
        prevd = D[t - 1]
        rows.append(dict(tk=tk, d=D[t], kind=kind, st=st, dist=(c[t] - level(t)) / a[t], vol_x=v[t] / av[t - 1],
                         drop=rets.min() * 100, atrp=a[t] / c[t] * 100, ev=max(evs) if evs else np.nan, ev_cov=len(evs),
                         ext=(c[t] - c[t - 60]) / a[t], up=bool(c[t] > e200[t] and e50[t] > e200[t]),
                         event=bool(D[t] in er or prevd in er), has_er=bool(er),
                         r20=r20, r20x=r20x, r60=r60, r60x=r60x,
                         max20=(h[t + 1:t + 21].max() / c[t] - 1) * 100 if t + 20 <= n - 1 else np.nan))
    if k % 50 == 0: print(k, tk, len(rows), f"{time.time() - t0:.0f}s", flush=True)
R = pd.DataFrame(rows); R.to_parquet(f"{OUT}/breaks.parquet", index=False)
print("events", len(R), "tickers", R.tk.nunique(), f"{time.time() - t0:.0f}s")
