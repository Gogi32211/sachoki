"""MASS_FIRE_DAY_V1 — is a day when bottom setups fire on many names a market-level signal? (k=2) See spec.json."""
import os, sys, json, time, hashlib, warnings; warnings.filterwarnings("ignore")
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{R}/backend")
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import duckdb, edge_replay as ER
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; rng = np.random.default_rng(20261023); Q = 0.05 / 2 / 2 * 100
MINE, VERIFY = ("2021-10-01", "2023-12-31"), ("2024-01-01", "2026-07-20")
BOTTOM = ["E_qzcapit", "E_washout", "E_dl1", "E_t1capbounce", "E_h1bottom", "E_z1gcrown", "E_z9hl", "E_z1gt36", "E_z1gt4",
          "E_zabsorb", "E_coilfloor", "E_spring", "E_confluence"]
ANY = sorted({c for _, c in ER.DISPLAY_SETUPS})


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


grp, as_of = ER._frame(64, 3_000_000); log("frame", len(grp), "as_of", as_of)
bot, anyf = set(), set()
for tk, g in grp.items():
    ds = g["date"].astype(str).str[:10].to_numpy()
    bc = [x for x in BOTTOM if x in g]; ac = [x for x in ANY if x in g]
    if bc:
        for d in ds[g[bc].fillna(False).astype(bool).any(axis=1).to_numpy()]: bot.add((tk, d))
    if ac:
        for d in ds[g[ac].fillna(False).astype(bool).any(axis=1).to_numpy()]: anyf.add((tk, d))
ER._CACHE.clear(); del grp
log("BOTTOM fire-days", len(bot), "· ANY", len(anyf))
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av FROM bars
    WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf()
SPY = a.execute("SELECT CAST(date AS VARCHAR)[:10] d, any_value(open) o, any_value(close) c FROM bars WHERE ticker='SPY' GROUP BY 1 ORDER BY 1").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); D = B.d.to_numpy()
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]; ends_of = np.repeat(ends, ends - starts)
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
liq = (c >= 8) & (c * B.av.to_numpy(float) >= 3e6) & np.isfinite(atrp)
ok = liq & (D >= MINE[0]) & (D <= VERIFY[1]) & (np.arange(n) + 61 < ends_of)
key = list(zip(tk, D))
isb = np.array([k in bot for k in key]); isa = np.array([k in anyf for k in key])
W = pd.DataFrame({"d": D[ok], "b": isb[ok], "a": isa[ok]}).groupby("d").agg(n=("b", "size"), nb=("b", "sum"), na=("a", "sum"))
W["sb"] = W.nb / W.n; W["sa"] = W.na / W.n
band = np.where(c >= 89, 2, np.where(c >= 21, 1, 0))
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda ix: np.searchsorted(qs, atrp[ix])
C = pd.DataFrame({"d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100}).dropna()
W["r"] = C.groupby("d").r.mean(); cm = C.groupby(["d", "b", "q"]).r.mean()
bi = np.flatnonzero(ok & isb)
F = pd.DataFrame({"d": D[bi], "ret": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in bi]) * 100})
F["adj"] = F.ret - cm.reindex(pd.MultiIndex.from_arrays([D[bi], band[bi], aq(bi)])).to_numpy(); F = F.dropna()
sp = SPY.set_index("d"); so, sc = sp.o.to_numpy(float), sp.c.to_numpy(float); sd = sp.index.to_numpy()
spy20 = {sd[i]: (sc[min(i + 20, len(sc) - 1)] / so[i + 1] - 1) * 100 for i in range(len(sd) - 1)}
spy60 = {sd[i]: (sc[min(i + 60, len(sc) - 1)] / so[i + 1] - 1) * 100 for i in range(len(sd) - 1)}
log("days", len(W), "· BOTTOM fires with outcome", len(F))
mine_mask = (W.index >= MINE[0]) & (W.index <= MINE[1])


def episodes(thr, col="sb"):
    days = list(W.index); md = [d for d in days if W.at[d, col] > thr]
    pos = {d: i for i, d in enumerate(days)}; eps = []
    for d in md:
        if eps and pos[d] - pos[eps[-1][-1]] <= 5: eps[-1].append(d)
        else: eps.append([d])
    return eps


def run(thr, col="sb", verbose=False):
    eps = episodes(thr, col); mass = {d for e in eps for d in e}
    anchors = [e[0] for e in eps]
    other_r = W.r[~W.index.isin(mass)].dropna()
    ra = np.array([W.at[a_, "r"] for a_ in anchors], float)
    Fm = F[F.d.isin(mass)]; Fo = F[~F.d.isin(mass)]
    ep_of = {d: k for k, e in enumerate(eps) for d in e}
    em = Fm.groupby(Fm.d.map(ep_of)).adj.mean().reindex(range(len(eps))).to_numpy()
    def boot(v, base):
        v = v[np.isfinite(v)]
        if len(v) < 2: return (float(np.nanmean(v) - base) if len(v) else np.nan, np.nan, np.nan)
        I = rng.integers(0, len(v), (2000, len(v))); return float(v.mean() - base), *np.percentile(v[I].mean(1) - base, [Q, 100 - Q])
    A = boot(ra, other_r.mean()); Bt = boot(em, Fo.adj.mean())
    win = lambda lo, hi: [i for i, a_ in enumerate(anchors) if lo <= a_ <= hi]
    split = {}
    for wn, (lo, hi) in (("MINE", MINE), ("VERIFY", VERIFY)):
        ix = win(lo, hi)
        oth = W.r[(~W.index.isin(mass)) & (W.index >= lo) & (W.index <= hi)].mean()
        fo = Fo[(Fo.d >= lo) & (Fo.d <= hi)].adj.mean()
        split[wn] = dict(n_ep=len(ix), A=round(float(np.nanmean(ra[ix]) - oth), 2) if ix else None,
                         B=round(float(np.nanmean(em[ix]) - fo), 2) if ix and np.isfinite(em[ix]).any() else None)
    if verbose:
        print(f"\nthreshold {col} > {thr:.4f}: {len(eps)} episodes, {len(mass)} mass days")
        print(f"{'anchor':10s} {'days':>4s} {'share':>6s} {'r_rand':>7s} {'SPY+20':>7s} {'SPY+60':>7s} {'fires':>6s} {'adj':>6s}")
        for k, e in enumerate(eps):
            a_ = e[0]; nf = int(Fm.d.isin(e).sum())
            print(f"{a_:10s} {len(e):4d} {W.loc[e, col].max():6.1%} {W.at[a_, 'r']:+7.2f} {spy20.get(a_, np.nan):+7.2f} {spy60.get(a_, np.nan):+7.2f} {nf:6d} {em[k]:+6.2f}")
        print(f"non-mass days: random long r {other_r.mean():+.2f} · BOTTOM fires adj {Fo.adj.mean():+.2f}")
    return dict(thr=thr, n_ep=len(eps), A=[round(x, 2) for x in A], B=[round(x, 2) for x in Bt], split=split)


p99 = float(np.quantile(W.sb[mine_mask], 0.99))
main = run(p99, "sb", verbose=True)
for t_ in ("A", "B"):
    v = main[t_]; s = main["split"]
    same = s["MINE"][t_] is not None and s["VERIFY"][t_] is not None and np.sign(s["MINE"][t_]) == np.sign(s["VERIFY"][t_]) == np.sign(v[0])
    main[t_ + "_verdict"] = "PASS" if (np.isfinite(v[1]) and (v[1] > 0 or v[2] < 0) and same) else "NULL"
print(f"\nA (random long after a mass day − other days): {main['A']} · MINE {main['split']['MINE']['A']} / VERIFY {main['split']['VERIFY']['A']} → {main['A_verdict']}")
print(f"B (BOTTOM fires on mass days − on other days, adj): {main['B']} · MINE {main['split']['MINE']['B']} / VERIFY {main['split']['VERIFY']['B']} → {main['B_verdict']}")
print("\nstability (BOTTOM breadth):")
for qq in (0.95, 0.98, 0.995):
    r_ = run(float(np.quantile(W.sb[mine_mask], qq)), "sb"); print(f"  p{qq*100:g}: {r_['n_ep']} episodes · A {r_['A']} · B {r_['B']}")
print("\nANY-edge breadth p99 (descriptive):")
pa = float(np.quantile(W.sa[mine_mask], 0.99)); r_ = run(pa, "sa", verbose=True); print(f"  A {r_['A']} · B {r_['B']}")
json.dump(dict(seal=SEAL, p99=p99, main=main), open(f"{H}/RESULT.json", "w"), indent=1, default=str)
