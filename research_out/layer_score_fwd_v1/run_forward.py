"""LAYER_SCORE_FWD_V1 — FORWARD, sealed 2026-10-23 (k=1). Reads ONCE, not before 2027-04-01.
usage: python run_forward.py <seal16> [--census]"""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
FROZEN = {"layer_score_model.txt": "eceae5afceb8957e", "layer_score_baseline.txt": "54f4cc3de22d0a04", "frozen_layer_score.py": "8c29ef1e4e62ce01"}
for f_, h_ in FROZEN.items():
    assert hashlib.sha256(open(f"{H}/{f_}", "rb").read()).hexdigest()[:16] == h_, f"frozen file changed: {f_}"
sys.path.insert(0, f"{R}/backend"); sys.path.insert(0, H)
import frozen_layer_score as LS
LS.DATA = f"{R}/data"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015
import datetime as dt
CENSUS = "--census" in sys.argv
FWD, READ_AFTER = ("2026-07-21", "2026-12-31"), "2027-04-01"
LEDGER = os.path.join(H, "READ_LEDGER.json"); today = dt.date.today().isoformat()
if not CENSUS:
    if today < READ_AFTER:
        raise SystemExit(f"refusing: forward read not before {READ_AFTER} (today {today}); use --census")
    led = json.load(open(LEDGER)) if os.path.exists(LEDGER) else {"reads": []}
    if led["reads"]:
        raise SystemExit("refusing: this read was already done (see READ_LEDGER.json)")
    led["reads"].append({"at": dt.datetime.now().isoformat(timespec="seconds"), "seal": SEAL})
    json.dump(led, open(LEDGER, "w"), indent=1)
Q = 0.05 / 2 * 100; rng = np.random.default_rng(20261023)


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


B = LS.load_bars("2026-05-01"); n = len(B); tk = B.ticker.to_numpy(); D = B.d.to_numpy()
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]; ends_of = np.repeat(ends, ends - starts)
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
liq = LS.liquid_mask(B); inwin = (D >= FWD[0]) & (D <= FWD[1])
rows = np.flatnonzero(liq & inwin)
meta = json.load(open(f"{H}/layer_score_model.meta.json"))
Fx, _ = LS.build_features(B, rows, vocab=meta["vocab"])
cov = {k: round(float(np.isfinite(Fx[k]).mean()), 3) for k in ("v7_ratio", "lb_nv_pos", "lv_tier", "ov_event_k", "phys_e_raw_r")}
print(f"window {FWD} · liquid bars {len(rows)} · dates {len(set(D[rows]))} · last bar in DB {D.max()} · coverage {cov}")
if CENSUS:
    raise SystemExit(0)
import lightgbm as lgb
pf = lgb.Booster(model_file=f"{H}/layer_score_model.txt").predict(Fx[meta["features"]])
pb = lgb.Booster(model_file=f"{H}/layer_score_baseline.txt").predict(Fx[meta["base_features"]])
ok = np.isfinite(atrp) & (np.arange(n) + 61 < ends_of)
band = np.where(c >= 89, "89+", np.where(c >= 21, "21-89", "8-21"))
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[(liq & inwin & ok)[ctrl]]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda ix: np.searchsorted(qs, atrp[ix])
C = pd.DataFrame({"d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100}).dropna()
cm = C.groupby(["d", "b", "q"]).r.mean()
F = pd.DataFrame({"i": rows, "d": D[rows], "band": band[rows], "pf": pf, "pb": pb})
F = F[ok[rows]].reset_index(drop=True); ix = F.i.to_numpy()
F["ret"] = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ix]) * 100
F["adj"] = F.ret - cm.reindex(pd.MultiIndex.from_arrays([F.d, F.band, aq(ix)])).to_numpy()
F = F[F.adj.notna()].reset_index(drop=True)
F["qf"] = np.minimum((F.groupby("d").pf.rank(pct=True) * 5).apply(np.ceil), 5).astype(int)
F["qb"] = np.minimum((F.groupby("d").pb.rank(pct=True) * 5).apply(np.ceil), 5).astype(int)
F["dec"] = np.minimum((F.groupby("d").pf.rank(pct=True) * 10).apply(np.ceil), 10).astype(int)
log(f"events {len(F)} · dates {F.d.nunique()}")


def spread_boot(G, nb=2000):
    days, di = np.unique(G.d.to_numpy(), return_inverse=True); x = G.adj.to_numpy(); nd = len(days)
    def parts(m):
        return np.bincount(di, x * m, nd), np.bincount(di, m.astype(float), nd)
    P = {k: parts(G[col].to_numpy() == v) for k, col, v in (("ft", "qf", 5), ("fb", "qf", 1), ("bt", "qb", 5), ("bb", "qb", 1))}
    def stat(I):
        m = {k: s[I].sum(-1) / w[I].sum(-1) for k, (s, w) in P.items()}
        return m["ft"] - m["fb"], m["bt"] - m["bb"]
    sf, sb = stat(np.arange(nd)); I = rng.integers(0, nd, (nb, nd)); bf, bb = stat(I)
    pct = lambda a: tuple(np.percentile(a, [Q, 100 - Q]))
    return (float(sf - sb), *pct(bf - bb)), (float(sf), *pct(bf)), (float(sb), *pct(bb))


dlt, sfull, sbase = spread_boot(F)
print(f"A  Δ spread {dlt[0]:+.2f} [{dlt[1]:+.2f},{dlt[2]:+.2f}] · full {sfull[0]:+.2f} [{sfull[1]:+.2f},{sfull[2]:+.2f}] · baseline {sbase[0]:+.2f} [{sbase[1]:+.2f},{sbase[2]:+.2f}]")
verdict = "PASS" if (dlt[0] > 0 and dlt[1] > 0) else "NULL"
print("quintiles full :", F.groupby("qf").adj.mean().round(2).to_dict())
print("quintiles base :", F.groupby("qb").adj.mean().round(2).to_dict())
print("deciles (ls_pct):", F.groupby("dec").adj.mean().round(2).to_dict())
for b_ in ("8-21", "21-89", "89+"):
    G = F[F.band == b_]; print(f"${b_:6s} n {len(G)} Δ {spread_boot(G, 200)[0][0]:+.2f}")
for m_, G in F.groupby(F.d.str[:7]):
    print(f"{m_} n {len(G)} Δ {spread_boot(G, 200)[0][0]:+.2f}")
print("VERDICT:", verdict)
json.dump(dict(window=FWD, seal=SEAL, n=len(F), delta=[round(x, 3) for x in dlt], full=[round(x, 3) for x in sfull], baseline=[round(x, 3) for x in sbase],
               verdict=verdict, read_at=dt.datetime.now().isoformat(timespec="seconds")), open(os.path.join(H, "RESULT.json"), "w"), indent=1)
