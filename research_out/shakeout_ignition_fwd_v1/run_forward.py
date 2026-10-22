"""SHAKEOUT_IGNITION_FWD_V1 — FORWARD, sealed 2026-10-22 (k=1). Reads ONCE, not before 2027-12-01.
usage: python run_forward.py <seal16> [--census] [--extension]
  --census     counts events in the window, reads no outcome, allowed any time
  --extension  the single pre-registered THIN extension (events to 2028-02-29, read >= 2028-06-01)"""
import os, sys, json, hashlib, time, datetime as dt
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
CENSUS = "--census" in sys.argv; EXTEND = "--extension" in sys.argv
FWD, READ_AFTER = (("2026-09-01", "2028-02-29"), "2028-06-01") if EXTEND else (("2026-09-01", "2027-08-31"), "2027-12-01")
S_ = 0.0015; rng = np.random.default_rng(20261022)
LEDGER = os.path.join(H, "READ_LEDGER.json"); today = dt.date.today().isoformat()
if not CENSUS:
    if today < READ_AFTER:
        raise SystemExit(f"refusing: forward read not before {READ_AFTER} (today {today}); use --census")
    led = json.load(open(LEDGER)) if os.path.exists(LEDGER) else {"reads": []}
    if any(r.get("extension") == EXTEND for r in led["reads"]):
        raise SystemExit("refusing: this read was already done (see READ_LEDGER.json)")
    led["reads"].append({"at": dt.datetime.now().isoformat(timespec="seconds"), "extension": EXTEND, "seal": SEAL})
    json.dump(led, open(LEDGER, "w"), indent=1)


@njit(cache=True)
def trail_ret(o, h, l, c, atrp, b, jend, stop_px):
    e = o[b + 1] * (1 + S_)
    if not (e > 0): return np.nan
    tr = atrp[b] * 12.0
    if not (tr == tr): return np.nan
    tr = min(max(tr, 0.15), 0.60); pk = e
    hd = e * 0.85 if stop_px <= 0 else stop_px
    if hd >= e: return np.nan
    end = min(b + 61, jend)
    for q in range(b + 1, end):
        if q > b + 1 and o[q] <= hd: return o[q] / e - 1 - S_
        if l[q] <= hd: return hd / e - 1 - S_ if stop_px > 0 else -0.15 - S_
        pk = max(pk, h[q]); ts = pk * (1 - tr)
        if q > b + 1 and o[q] <= ts: return o[q] / e - 1 - S_
        if l[q] <= ts: return ts / e - 1 - S_
    return c[end - 1] / e - 1 - S_


a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av,
    coalesce(vol_bucket,'') vb FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts); D = B.d.to_numpy()
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c; vb = B.vb.to_numpy()
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D]))
A = pd.read_parquet(f"{R}/data/anatomy_signals.parquet", columns=["ticker", "date", "v", "rs"]); A["date"] = A.date.astype(str).str[:10]
A["bi"] = pos.reindex(pd.MultiIndex.from_arrays([A.ticker.to_numpy(), A.date.to_numpy()])).to_numpy(); A = A[A.bi.notna()]
ai = A.bi.astype(np.int64).to_numpy()
v = np.full(n, "", dtype=object); v[ai] = A.v.fillna("").to_numpy(); rs = np.zeros(n, bool); rs[ai] = A.rs.fillna(False).to_numpy(bool)
px = pd.read_parquet(f"{R}/data/etf_px.parquet"); px.index = px.index.astype(str).str[:10]
sm = json.load(open(f"{R}/data/sector_map.json"))
S2E = {"Technology": "XLK", "Healthcare": "XLV", "Financials": "XLF", "Industrials": "XLI", "Materials": "XLB", "Consumer Discretionary": "XLY",
       "Consumer Staples": "XLP", "Energy": "XLE", "Utilities": "XLU", "Communication Services": "XLC", "Real Estate": "XLRE"}
sec = np.zeros(n, bool)
for s, e in zip(starts, ends):
    et = S2E.get(sm.get(tk[s], ""), "SPY"); ds = pd.Index(D[s:e])
    with np.errstate(invalid="ignore", divide="ignore"):
        r = c[s:e] / px[et].reindex(ds).to_numpy(float)
    ee = pd.Series(r).ewm(span=200, adjust=False, min_periods=120).mean().to_numpy(); sec[s:e] = (r > ee) & ~np.isnan(ee)
G = pd.Series(tk)
roll = lambda x, w, fn: pd.Series(x).groupby(G, sort=False).transform(lambda y: getattr(y.rolling(w, min_periods=w), fn)()).to_numpy()
both10 = roll((rs & sec).astype(float), 10, "min") == 1
floor2 = roll((((v == "rev") | (v == "shake")) & rs).astype(float), 10, "sum") >= 2
shake = (roll(h, 15, "max") - roll(l, 10, "min")) >= 3 * atr
ign = (v == "cont") & np.isin(vb, ["B", "VB"])
liq = (c >= 8) & (c * B.av.to_numpy(float) >= 3e6)
inwin = (D >= FWD[0]) & (D <= FWD[1])
raw = np.flatnonzero(both10 & floor2 & shake & ign & liq & inwin)
keep, last = [], {}
for i in raw:
    if i - last.get(tk[i], -99) > 20: keep.append(i); last[tk[i]] = i
idx = np.array(keep, dtype=np.int64)
band = np.where(c >= 89, "89+", np.where(c >= 21, "21-89", "8-21"))
cen = {b: int((band[idx] == b).sum()) for b in ("8-21", "21-89", "89+")} if len(idx) else {}
print(f"window {FWD} · events {len(idx)} · by band {cen} · last bar in DB {D.max()}")
if CENSUS:
    raise SystemExit(0)
complete = idx[idx + 61 < ends_of[idx]]
if len(complete) < len(idx):
    print(f"note: {len(idx) - len(complete)} events lack a full 60-bar path and are excluded")
idx = complete
lo10 = np.array([l[i - 9:i + 1].min() for i in idx])
book = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i]), 0.0) for i in idx]) * 100
struct = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i]), float(lo10[k] - 0.5 * atr[i])) for k, i in enumerate(idx)]) * 100
ok = liq & inwin & np.isfinite(atrp) & (np.arange(n) + 61 < ends_of)
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl] & (ctrl >= 10)]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8])
clo = np.array([l[i - 9:i + 1].min() for i in ctrl])
C = pd.DataFrame({"d": D[ctrl], "b": band[ctrl], "q": np.searchsorted(qs, atrp[ctrl]),
                  "book": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i]), 0.0) for i in ctrl]) * 100,
                  "struct": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i]), float(clo[k] - 0.5 * atr[i])) for k, i in enumerate(ctrl)]) * 100})
cm = C.groupby(["d", "b", "q"])[["book", "struct"]].mean()
key = pd.MultiIndex.from_arrays([D[idx], band[idx], np.searchsorted(qs, atrp[idx])])
F = pd.DataFrame({"ticker": tk[idx], "d": D[idx], "band": band[idx], "book": book, "struct": struct,
                  "book_adj": book - cm["book"].reindex(key).to_numpy(), "struct_adj": struct - cm["struct"].reindex(key).to_numpy()})
F.to_csv(os.path.join(H, "RESULT_EXTENSION_events.csv" if EXTEND else "RESULT_events.csv"), index=False)


def ci(x, d, nb=2000):
    m = np.isfinite(x); x, d = x[m], d[m]
    days, ix = np.unique(d, return_inverse=True); sx = np.bincount(ix, x); nx = np.bincount(ix)
    I = rng.integers(0, len(days), (nb, len(days))); return float(x.mean()), *np.percentile(sx[I].sum(1) / nx[I].sum(1), [2.5, 97.5]), int(m.sum())


out = {}
for b_ in ("21-89", "8-21", "89+"):
    G_ = F[F.band == b_]
    for col in ("book_adj", "struct_adj"):
        if len(G_) >= 30:
            mu, lo, hi, nn = ci(G_[col].to_numpy(), G_.d.to_numpy())
            raw_ = G_[col.replace("_adj", "")].to_numpy(); raw_ = raw_[np.isfinite(raw_)]
            out[f"{b_}:{col}"] = dict(n=nn, mean=round(mu, 3), ci=[round(lo, 3), round(hi, 3)], win=round(float((raw_ > 0).mean()), 3))
            print(f"${b_:6s} {col:10s} n {nn:4d} mean {mu:+.2f} [{lo:+.2f},{hi:+.2f}] · raw win {100*(raw_ > 0).mean():.0f}%")
p = out.get("21-89:book_adj")
if p is None or p["n"] < 300:
    verdict = f"THIN ({0 if p is None else p['n']} < 300) — no verdict" + ("" if EXTEND else "; run the pre-registered --extension after 2028-06-01")
else:
    verdict = "PASS — beats a random entry with the same stop" if (p["mean"] > 0 and p["ci"][0] > 0) else "NULL"
print("VERDICT ($21-89 BOOK, k=1):", verdict)
json.dump(dict(window=FWD, seal=SEAL, census=cen, results=out, verdict=verdict, read_at=dt.datetime.now().isoformat(timespec="seconds")),
          open(os.path.join(H, "RESULT_EXTENSION.json" if EXTEND else "RESULT.json"), "w"), indent=1)
