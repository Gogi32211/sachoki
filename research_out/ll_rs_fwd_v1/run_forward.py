"""LL_RS_FWD_V1 — FORWARD, sealed 2026-10-22 (k=2). Reads ONCE, not before 2027-04-01.
usage: python run_forward.py <seal16> [--census] [--extension]"""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015
import datetime as dt
CENSUS = "--census" in sys.argv; EXTEND = "--extension" in sys.argv
FWD, READ_AFTER = (("2026-07-21", "2027-06-30"), "2027-10-01") if EXTEND else (("2026-07-21", "2026-12-31"), "2027-04-01")
LEDGER = os.path.join(H, "READ_LEDGER.json"); today = dt.date.today().isoformat()
if not CENSUS:
    if today < READ_AFTER:
        raise SystemExit(f"refusing: forward read not before {READ_AFTER} (today {today}); use --census")
    led = json.load(open(LEDGER)) if os.path.exists(LEDGER) else {"reads": []}
    if any(r.get("extension") == EXTEND for r in led["reads"]):
        raise SystemExit("refusing: this read was already done (see READ_LEDGER.json)")
    led["reads"].append({"at": dt.datetime.now().isoformat(timespec="seconds"), "extension": EXTEND, "seal": SEAL})
    json.dump(led, open(LEDGER, "w"), indent=1)
K = 2; Q = 0.05 / K / 2 * 100; rng = np.random.default_rng(20261022)


@njit(cache=True)
def trail_ret(o, h, l, c, atrp, b, jend):
    e = o[b + 1] * (1 + S_)
    if not (e > 0): return np.nan
    tr = atrp[b] * 12.0
    if not (tr == tr): return np.nan
    tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend)
    for q in range(b + 1, end):
        if q > b + 1 and o[q] <= hd: return o[q] / e - 1 - S_
        if l[q] <= hd: return -0.15 - S_
        pk = max(pk, h[q]); ts = pk * (1 - tr)
        if q > b + 1 and o[q] <= ts: return o[q] / e - 1 - S_
        if l[q] <= ts: return ts / e - 1 - S_
    return c[end - 1] / e - 1 - S_


@njit(cache=True)
def hl_flags(bottom, l, starts, ends, hl, kind, pct):
    """kind: 1 = HL, 2 = lower low, 3 = no prior bottom in t-30..t-10"""
    for s, e in zip(starts, ends):
        for t in range(s, e):
            if not bottom[t]: continue
            lo_j = max(s, t - 30); hi_j = t - 10
            mn = 1e18; found = False
            for j in range(lo_j, hi_j + 1):
                if bottom[j]:
                    found = True
                    if l[j] < mn: mn = l[j]
            if not found: kind[t] = 3
            elif l[t] > mn:
                hl[t] = True; kind[t] = 1; pct[t] = 100 * (l[t] / mn - 1)
            else: kind[t] = 2


a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av FROM bars
    WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts); D = B.d.to_numpy()
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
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
bottom = np.isin(v, ["rev", "shake"]) & rs & sec
hl = np.zeros(n, np.bool_); kind = np.zeros(n, np.int8); pct = np.full(n, np.nan)
hl_flags(bottom, l, starts.astype(np.int64), ends.astype(np.int64), hl, kind, pct)
liq = (c >= 8) & (c * B.av.to_numpy(float) >= 3e6)
inwin = (D >= FWD[0]) & (D <= FWD[1])
cen = {"LL": int((bottom & (kind == 2) & liq & inwin).sum()), "HL": int((bottom & (kind == 1) & liq & inwin).sum()), "no_prior": int((bottom & (kind == 3) & liq & inwin).sum())}
print(f"window {FWD} · census {cen} · last bar in DB {D.max()}")
if CENSUS:
    raise SystemExit(0)
ok = liq & inwin & np.isfinite(atrp) & (np.arange(n) + 61 < ends_of)
i_sndk = np.flatnonzero((tk == "SNDK") & (D == "2026-03-30"))
print("sanity SNDK 2026-03-30:", [(bool(hl[i]), int(kind[i]), round(float(pct[i]), 2)) for i in i_sndk])
band = np.where(c >= 89, "89+", np.where(c >= 21, "21-89", "8-21")); win = np.full(n, "FWD", dtype=object)
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda ix: np.searchsorted(qs, atrp[ix])
C = pd.DataFrame({"w": win[ctrl], "d": D[ctrl], "b": band[ctrl], "q": aq(ctrl),
                  "r": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100}).dropna()
cm = C.groupby(["w", "d", "b", "q"]).r.mean()
idx = np.flatnonzero(bottom & ok)
F = pd.DataFrame({"i": idx, "d": D[idx], "w": win[idx], "band": band[idx], "hl": hl[idx], "kind": kind[idx], "pct": pct[idx],
                  "ret": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in idx]) * 100})
F["adj"] = F.ret - cm.reindex(pd.MultiIndex.from_arrays([F.w, F.d, F.band, aq(idx)])).to_numpy()
F = F[F.adj.notna()].reset_index(drop=True); F["yr"] = F.d.str[:4]
F = F[F.kind.isin([1, 2])].reset_index(drop=True); F["ll"] = F.kind == 2
log(f"events LL {int(F.ll.sum())} · HL {int((~F.ll).sum())}")


def ci1(x, d, nb=2000):
    days, ix = np.unique(d, return_inverse=True); sx = np.bincount(ix, x); nx = np.bincount(ix)
    I = rng.integers(0, len(days), (nb, len(days))); return float(x.mean()), *np.percentile(sx[I].sum(1) / nx[I].sum(1), [Q, 100 - Q])


def ci2(G, ma, nb=2000):
    days, ix = np.unique(G.d.to_numpy(), return_inverse=True); x = G.adj.to_numpy(); mb = ~ma
    sa = np.bincount(ix, x * ma, len(days)); na = np.bincount(ix, ma.astype(float), len(days))
    sb = np.bincount(ix, x * mb, len(days)); nbb = np.bincount(ix, mb.astype(float), len(days))
    I = rng.integers(0, len(days), (nb, len(days)))
    return float(x[ma].mean() - x[mb].mean()), *np.percentile(sa[I].sum(1) / na[I].sum(1) - sb[I].sum(1) / nbb[I].sum(1), [Q, 100 - Q])


ma = F.ll.to_numpy(); out = {}
if ma.sum() < 1000:
    verdict = f"THIN (LL {int(ma.sum())} < 1000) — no verdict" + ("" if EXTEND else "; run the pre-registered --extension after 2027-10-01")
else:
    a_ = ci1(F.adj.to_numpy()[ma], F.d.to_numpy()[ma]); b_ = ci2(F, ma)
    out = {"A": a_, "B": b_}
    print(f"A  LL vs control {a_[0]:+.2f} [{a_[1]:+.2f},{a_[2]:+.2f}] · B  LL − HL {b_[0]:+.2f} [{b_[1]:+.2f},{b_[2]:+.2f}]")
    verdict = {k_: ("PASS" if (v_[0] > 0 and v_[1] > 0) else "NULL") for k_, v_ in out.items()}
for b_ in ("8-21", "21-89", "89+"):
    G = F[F.band == b_]; print(f"${b_:6s} LL n {int(G.ll.sum())} adj {G.adj[G.ll].mean():+.2f} · HL n {int((~G.ll).sum())} adj {G.adj[~G.ll].mean():+.2f}")
print("VERDICT:", verdict)
json.dump(dict(window=FWD, seal=SEAL, census=cen, results={k_: [round(x, 3) for x in v_] for k_, v_ in out.items()}, verdict=verdict,
               read_at=dt.datetime.now().isoformat(timespec="seconds")), open(os.path.join(H, "RESULT_EXTENSION.json" if EXTEND else "RESULT.json"), "w"), indent=1)
