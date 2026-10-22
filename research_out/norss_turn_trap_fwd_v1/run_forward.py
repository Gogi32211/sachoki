"""NORS_TURN_TRAP_FWD_V1 — FORWARD, sealed 2026-10-22 (k=2). Reads ONCE, not before 2027-10-01.
usage: python run_forward.py <seal16> [--census]   (--census counts events, reads no outcome, allowed any time)"""
import os, sys, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; FWD = ("2026-07-21", "2027-06-30"); READ_AFTER = "2027-10-01"
EXT = ("2026-07-21", "2027-12-31"); EXT_READ = "2028-04-01"
K = 2; Q = 0.05 / K / 2 * 100; NSHUF = 500
rng = np.random.default_rng(20261022)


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



import json, datetime as dt
CENSUS = "--census" in sys.argv
EXTEND = "--extension" in sys.argv
if EXTEND: FWD, READ_AFTER = EXT, EXT_READ
LEDGER = os.path.join(H, "READ_LEDGER.json")
today = dt.date.today().isoformat()
if not CENSUS:
    if today < READ_AFTER:
        raise SystemExit(f"refusing: forward read not before {READ_AFTER} (today {today}); use --census")
    led = json.load(open(LEDGER)) if os.path.exists(LEDGER) else {"reads": []}
    if any(r.get("extension") == EXTEND for r in led["reads"]):
        raise SystemExit("refusing: this read was already done (see READ_LEDGER.json)")
    led["reads"].append({"at": dt.datetime.now().isoformat(timespec="seconds"), "extension": EXTEND, "seal": SEAL})
    json.dump(led, open(LEDGER, "w"), indent=1)

a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av FROM bars
    WHERE universe<>'index' AND date >= DATE '2026-03-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts); D = B.d.to_numpy()
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
liq = (c * B.av.to_numpy(float) >= 3e6) & (c >= 21)
ok = (D >= FWD[0]) & (D <= FWD[1]) & liq & np.isfinite(atrp) & (np.arange(n) + 2 < ends_of)
band = np.where(c <= 89, "21-89", "89+")
A = pd.read_parquet(f"{R}/data/anatomy_signals.parquet", columns=["ticker", "date", "v", "rs"])
A["date"] = A.date.astype(str).str[:10]
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D]))
A["bi"] = pos.reindex(pd.MultiIndex.from_arrays([A.ticker.to_numpy(), A.date.to_numpy()])).to_numpy()
A = A[A.bi.notna()]; ai = A.bi.astype(np.int64).to_numpy()
v = np.full(n, "", dtype=object); v[ai] = A.v.fillna("").to_numpy(); rs = np.zeros(n, bool); rs[ai] = A.rs.fillna(False).to_numpy(bool)
cont = v == "cont"
p1v = np.r_[np.array([""], dtype=object), v[:-1]]; p1rs = np.r_[False, rs[:-1]]; s1 = np.r_[False, tk[1:] == tk[:-1]]
p2v = np.r_[np.array(["", ""], dtype=object), v[:-2]]; p2rs = np.r_[False, False, rs[:-2]]; s2 = np.r_[False, False, tk[2:] == tk[:-2]]
trap2 = cont & s1 & (p1v == "rev") & ~p1rs
trap3 = cont & s2 & (p1v == "cont") & (p2v == "rev") & ~p2rs
bot = (v == "rev") | (v == "shake"); recent = np.zeros(n, bool)
for k in range(1, 11):
    sh = np.zeros(n, bool); sh[k:] = bot[:-k]; recent |= sh & np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
nob = cont & ~recent
cen = {nm: {b: int((m_ & ok & (band == b)).sum()) for b in ("21-89", "89+")} for nm, m_ in (("TRAP2", trap2), ("TRAP3", trap3), ("NO_BOTTOM", nob))}
print(f"window {FWD} · census {json.dumps(cen, ensure_ascii=False)}")
if CENSUS:
    raise SystemExit(0)


def score(idx):
    return np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in idx]) * 100


ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
cr = score(ctrl); m = np.isfinite(cr); ctrl, cr = ctrl[m], cr[m]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda idx: np.searchsorted(qs, atrp[idx])
cmean = pd.DataFrame({"d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": cr}).groupby(["d", "b", "q"]).r.mean()
F = []
for m_, nm in ((trap2, "TRAP2"), (trap3, "TRAP3"), (nob, "NO_BOTTOM")):
    idx = np.flatnonzero(m_ & ok); r = score(idx)
    G = pd.DataFrame({"cell": nm, "d": D[idx], "band": band[idx], "ret": r})
    G["adj"] = G.ret - cmean.reindex(pd.MultiIndex.from_arrays([G.d, G.band, aq(idx)])).to_numpy(); F.append(G[G.adj.notna()])
F = pd.concat(F, ignore_index=True)
MIN = {"TRAP2": 1500, "TRAP3": 500}
out = {}
for cell in ("TRAP2", "TRAP3"):
    G = F[F.cell.isin([cell, "NO_BOTTOM"])]; na_ = int((G.cell == cell).sum())
    if na_ < MIN[cell]:
        out[cell] = f"THIN ({na_} < {MIN[cell]}) — no verdict; run the pre-registered --extension after {EXT_READ}"; print(cell, out[cell]); continue
    x = G.adj.to_numpy(); ma = (G.cell == cell).to_numpy(); dl = x[ma].mean() - x[~ma].mean()
    days, ix = np.unique(G.d.to_numpy(), return_inverse=True)
    sa = np.bincount(ix, x * ma, len(days)); na = np.bincount(ix, ma.astype(float), len(days))
    sb = np.bincount(ix, x * ~ma, len(days)); nb = np.bincount(ix, (~ma).astype(float), len(days))
    I = rng.integers(0, len(days), (2000, len(days))); lo, hi = np.percentile(sa[I].sum(1) / na[I].sum(1) - sb[I].sum(1) / nb[I].sum(1), [Q, 100 - Q])
    pl = []
    for _ in range(NSHUF):
        p = rng.permutation(len(x)); pl.append(x[p[:na_]].mean() - x[p[na_:]].mean())
    pp = float((np.abs(pl) >= abs(dl)).mean())
    bands = {b: G[(G.band == b) & ma].adj.mean() - G[(G.band == b) & ~ma].adj.mean() for b in ("21-89", "89+")}
    ok_ = dl < 0 and hi < 0 and pp < 0.05 and all(v_ < 0 for v_ in bands.values())
    out[cell] = dict(n=na_, delta=round(dl, 3), ci=[round(lo, 3), round(hi, 3)], placebo_p=pp, bands={k: round(v_, 3) for k, v_ in bands.items()},
                     verdict="PASS — trap confirmed (veto candidate)" if ok_ else "NULL")
    print(cell, json.dumps(out[cell], ensure_ascii=False))
json.dump(dict(window=FWD, census=cen, results=out, read_at=dt.datetime.now().isoformat(timespec="seconds")),
          open(os.path.join(H, "RESULT_EXTENSION.json" if EXTEND else "RESULT.json"), "w"), indent=1, ensure_ascii=False)
log("done")
