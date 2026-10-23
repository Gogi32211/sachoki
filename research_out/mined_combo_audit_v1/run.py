"""MINED_COMBO_AUDIT_V1 — audit of the brain miner's four stable combos (k=0). See spec.json."""
import os, sys, json, time, hashlib, warnings; warnings.filterwarnings("ignore")
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{R}/backend")
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import duckdb, edge_replay as ER
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; rng = np.random.default_rng(20261023)
SPEC = json.load(open(f"{H}/spec.json")); COMBOS = SPEC["combos"]; LAST = "2026-07-20"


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


grp, as_of = ER._frame(64, 3_000_000); log("frame", len(grp), "tickers, as_of", as_of)
need = sorted({x for b, c in COMBOS.values() for x in (b, c)})
rows = []
for tk, g in grp.items():
    if not all(x in g for x in need): continue
    m = g[[b for b, _ in COMBOS.values()]].any(axis=1).to_numpy()
    if not m.any(): continue
    sub = g.loc[m, ["date"] + need].copy(); sub["ticker"] = tk; rows.append(sub)
FI = pd.concat(rows, ignore_index=True); FI["d"] = FI.date.astype(str).str[:10]
log("base fire rows", len(FI))
# 1) reproduction with the miner's own exit
repro = {}
for cid, (b, c) in COMBOS.items():
    for name, mk in ((cid, lambda g: g[b] & g[c]), (b, lambda g: g[b])):
        if name in repro: continue
        for g in grp.values():
            g["__T"] = mk(g) if (b in g and c in g) else False
        tr = ER._pathsim(grp, "__T", "trail", 0.10, 0.25, 0.25, 60)
        repro[name] = dict(n=int(len(tr)), median=round(float(tr.ret.median()) if len(tr) else np.nan, 2),
                           mean=round(float(tr.ret.mean()) if len(tr) else np.nan, 2))
for g in grp.values():
    g.drop(columns="__T", inplace=True, errors="ignore")
ER._CACHE.clear(); del grp
log("reproduction (miner exit):", repro)
# 2) book exit + ATR-matched control from the DB
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av FROM bars
    WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); D = B.d.to_numpy()
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]; ends_of = np.repeat(ends, ends - starts)
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
ok = (c >= 5) & np.isfinite(atrp) & (D >= "2021-10-01") & (D <= LAST) & (np.arange(n) + 61 < ends_of)
liq = ok & (c >= 8) & (c * B.av.to_numpy(float) >= 3e6)
band = np.where(c >= 89, 2, np.where(c >= 21, 1, 0))
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[liq[ctrl]]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda ix: np.searchsorted(qs, atrp[ix])
C = pd.DataFrame({"d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100}).dropna()
cm = C.groupby(["d", "b", "q"]).r.mean()
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D]))
FI["i"] = pos.reindex(pd.MultiIndex.from_arrays([FI.ticker, FI.d])).to_numpy()
FI = FI[FI.i.notna()].copy(); FI["i"] = FI.i.astype(int); FI = FI[ok[FI.i.to_numpy()]].reset_index(drop=True)
ii = FI.i.to_numpy()
FI["ret"] = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ii]) * 100
FI["adj"] = FI.ret - cm.reindex(pd.MultiIndex.from_arrays([D[ii], band[ii], aq(ii)])).to_numpy()
FI = FI[FI.adj.notna()].reset_index(drop=True); FI["yr"] = FI.d.str[:4]
log("fires with outcome", len(FI))


def ci_mean(x, d, nb=2000):
    days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix)
    I = rng.integers(0, len(days), (nb, len(days))); return float(x.mean()), *np.percentile(s[I].sum(1) / w[I].sum(1), [2.5, 97.5])


def ci_diff(xa, da, xb, db, nb=2000):
    days = np.unique(np.r_[da, db]); ia = np.searchsorted(days, da); ib = np.searchsorted(days, db); nd = len(days)
    sa, wa = np.bincount(ia, xa, nd), np.bincount(ia, None, nd); sb, wb = np.bincount(ib, xb, nd), np.bincount(ib, None, nd)
    I = rng.integers(0, nd, (nb, nd))
    with np.errstate(invalid="ignore"):
        bd = sa[I].sum(1) / wa[I].sum(1) - sb[I].sum(1) / wb[I].sum(1)
    return float(xa.mean() - xb.mean()), *np.nanpercentile(bd, [2.5, 97.5])


out = {}
for cid, (b, cnd) in COMBOS.items():
    base = FI[FI[b].astype(bool)]; comb = base[base[cnd].astype(bool)]; rest = base[~base[cnd].astype(bool)]
    x, d = comb.adj.to_numpy(), comb.d.to_numpy()
    m_ = ci_mean(x, d); lift = ci_diff(x, d, rest.adj.to_numpy(), rest.d.to_numpy())
    byday = comb.groupby("d").adj.sum().sort_values(ascending=False)
    top2 = float(byday.head(2).sum() / byday.sum()) if byday.sum() > 0 else float("nan")
    k = len(comb); pl = np.array([base.adj.to_numpy()[rng.choice(len(base), k, replace=False)].mean() for _ in range(500)]) if 0 < k < len(base) else np.array([np.nan])
    pct = float((pl < x.mean()).mean())
    mine = comb[comb.d <= "2023-12-31"]; ver = comb[comb.d >= "2024-01-01"]
    yr = comb.groupby("yr").adj.agg(["mean", "size"]).round(2)
    r = dict(n=k, days=int(comb.d.nunique()), base_n=len(base),
             raw_book_median=round(float(comb.ret.median()), 2), raw_book_mean=round(float(comb.ret.mean()), 2),
             adj_mean=[round(v, 2) for v in m_], base_adj_mean=round(float(base.adj.mean()), 2), lift_vs_rest=[round(v, 2) for v in lift],
             placebo_pct=round(pct, 3), placebo_mean=round(float(np.nanmean(pl)), 2),
             top2_day_share=round(top2, 3), mine_adj=round(float(mine.adj.mean()), 2) if len(mine) else None, mine_n=len(mine),
             verify_adj=round(float(ver.adj.mean()), 2) if len(ver) else None, verify_n=len(ver),
             share_2025=round(float((comb.yr == "2025").mean()), 3),
             per_year={y: f"{v['mean']:+.2f} (n {int(v['size'])})" for y, v in yr.iterrows()},
             miner_exit_combo=repro.get(cid), miner_exit_base=repro.get(b))
    out[cid] = r
    print(f"\n### {cid}  ({b} ∧ {cnd})")
    for k_, v_ in r.items(): print(f"  {k_:18s} {v_}")
json.dump(dict(seal=SEAL, frame_as_of=str(as_of), results=out), open(f"{H}/RESULT.json", "w"), indent=1, default=str)
