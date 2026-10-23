"""LIQUIDITY_V1 — Net Liquidity / credit / USD states vs a random long and vs EDGE fires (k=4). See spec.json."""
import os, sys, json, time, hashlib, warnings; warnings.filterwarnings("ignore")
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{R}/backend")
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import duckdb
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; rng = np.random.default_rng(20261023); K = 4; Q = 0.05 / K / 2 * 100
MINE, VERIFY = ("2021-10-01", "2023-12-31"), ("2024-01-01", "2026-07-20")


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


# ── macro states (point-in-time) ─────────────────────────────────────────────
F = lambda s: pd.read_csv(f"{R}/data/macro/{s}.csv", parse_dates=["observation_date"], na_values=".").set_index("observation_date").iloc[:, 0].dropna()
w, tga, rrp = F("WALCL"), F("WTREGEN"), F("RRPONTSYD")
nl = (w - tga - rrp.resample("W-WED").last().reindex(w.index) * 1000).dropna()
nl_tab = pd.DataFrame({"nl": nl, "ma13": nl.rolling(13).mean(), "ch4": nl.pct_change(4, fill_method=None) * 100})
nl_tab.index = nl_tab.index + pd.Timedelta(days=2)                  # usable from Friday
baa = F("BAA10Y"); baa.index = baa.index + pd.Timedelta(days=1)
usd = F("DTWEXBGS"); usd.index = usd.index + pd.Timedelta(days=8)
crv = F("T10Y2Y"); crv.index = crv.index + pd.Timedelta(days=1)

a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av FROM bars
    WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); D = B.d.to_numpy()
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]; ends_of = np.repeat(ends, ends - starts)
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
days = pd.DatetimeIndex(sorted(set(D)))
asof = lambda s: s.sort_index().reindex(days.union(s.index)).ffill().reindex(days)
NLd = asof(nl_tab["nl"]); MAd = asof(nl_tab["ma13"]); CH4 = asof(nl_tab["ch4"])
BAAd = asof(baa); USDd = asof(usd); CRVd = asof(crv)
ST = pd.DataFrame(index=days.strftime("%Y-%m-%d"))
ST["NL_UP"] = (NLd > MAd).to_numpy()
ST["NL_DROP"] = (CH4 < -3).to_numpy()
b20 = (BAAd - BAAd.shift(20)).to_numpy(); u20 = (USDd / USDd.shift(20) - 1).to_numpy() * 100
mine_mask = (ST.index >= MINE[0]) & (ST.index <= MINE[1])
ST["CREDIT_WIDEN"] = b20 > np.nanpercentile(b20[mine_mask], 90)
ST["USD_UP"] = u20 > np.nanpercentile(u20[mine_mask], 90)
ST["CURVE_INV"] = (CRVd < 0).to_numpy()
log("state thresholds: BAA 20d Δ p90", round(float(np.nanpercentile(b20[mine_mask], 90)), 3), "pp · USD 20d p90", round(float(np.nanpercentile(u20[mine_mask], 90)), 2), "%")

# ── outcomes ────────────────────────────────────────────────────────────────
liq = (c >= 8) & (c * B.av.to_numpy(float) >= 3e6) & np.isfinite(atrp)
ok = liq & (D >= MINE[0]) & (D <= VERIFY[1]) & (np.arange(n) + 61 < ends_of)
band = np.where(c >= 89, 2, np.where(c >= 21, 1, 0))
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda ix: np.searchsorted(qs, atrp[ix])
C = pd.DataFrame({"d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100}).dropna()
r_d = C.groupby("d").r.mean(); cm = C.groupby(["d", "b", "q"]).r.mean()
log("control bars", len(C), "· days", len(r_d))
import edge_replay as ER
grp, as_of = ER._frame(60, 3_000_000)
hits = set()
for t_, g in grp.items():
    for d_, codes in ER._edges_from_group(g).items():
        if codes: hits.add((t_, str(d_)[:10]))
ER._CACHE.clear(); del grp
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D]))
ei = pos.reindex(pd.MultiIndex.from_tuples(sorted(hits))).dropna().astype(int).to_numpy(); ei = ei[ok[ei]]
E = pd.DataFrame({"d": D[ei], "r": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ei]) * 100})
E["adj"] = E.r - cm.reindex(pd.MultiIndex.from_arrays([D[ei], band[ei], aq(ei)])).to_numpy()
e_d = E.dropna().groupby("d").adj.mean()
log("edge fire-days", len(E), "· days", len(e_d), "· frame as_of", as_of)


def block_diff(y, s, blk=20, nb=2000):
    """mean(y | s) − mean(y | ~s) with a moving-block bootstrap over consecutive trading days."""
    y = np.asarray(y, float); s = np.asarray(s, bool); m = np.isfinite(y); y, s = y[m], s[m]; n_ = len(y)
    est = y[s].mean() - y[~s].mean()
    k_ = int(np.ceil(n_ / blk)); st = rng.integers(0, n_ - blk + 1, (nb, k_)); idx = (st[:, :, None] + np.arange(blk)).reshape(nb, -1)[:, :n_]
    ys, ss = y[idx], s[idx]
    with np.errstate(invalid="ignore"):
        bd = (ys * ss).sum(1) / ss.sum(1) - (ys * ~ss).sum(1) / (~ss).sum(1)
    return float(est), *np.nanpercentile(bd, [Q, 100 - Q]), int(s.sum()), int((~s).sum())


def spells(s):
    s = np.asarray(s, bool); return int(s[0]) + int(((s[1:]) & ~s[:-1]).sum())


TESTS = {"A1": ("NL_UP", "r"), "A2": ("NL_DROP", "r"), "B1": ("NL_UP", "e"), "B2": ("CREDIT_WIDEN", "r"),
         "dUSD": ("USD_UP", "r"), "dCURVE": ("CURVE_INV", "r"), "dUSD_e": ("USD_UP", "e"), "dCREDIT_e": ("CREDIT_WIDEN", "e")}
res = {}
for name, (state, ser) in TESTS.items():
    Y = r_d if ser == "r" else e_d
    row = {}
    for wn, (lo, hi) in (("MINE", MINE), ("VERIFY", VERIFY)):
        idx = [x for x in Y.index if lo <= x <= hi]
        st = ST.loc[idx, state].to_numpy(); y = Y.loc[idx].to_numpy()
        est, cl, ch, n1, n0 = block_diff(y, st)
        yrs = {}
        for yr in sorted({x[:4] for x in idx}):
            ii = [j for j, x in enumerate(idx) if x[:4] == yr]; s_ = st[ii]; y_ = y[ii]
            yrs[yr] = round(float(np.nanmean(y_[s_]) - np.nanmean(y_[~s_])), 2) if s_.any() and (~s_).any() else None
        row[wn] = dict(diff=round(est, 3), ci=[round(cl, 3), round(ch, 3)], n_state=n1, n_other=n0, spells=spells(st), share=round(n1 / (n1 + n0), 3),
                       years=yrs, mean_state=round(float(np.nanmean(y[st])), 2), mean_other=round(float(np.nanmean(y[~st])), 2))
    m_, v_ = row["MINE"], row["VERIFY"]
    sgn = np.sign(v_["diff"]); yrs_ok = sum(1 for x in v_["years"].values() if x is not None and np.sign(x) == sgn)
    row["verdict"] = ("PASS" if (np.sign(m_["diff"]) == sgn and (v_["ci"][0] > 0 or v_["ci"][1] < 0) and yrs_ok >= 2) else "NULL") if name in ("A1", "A2", "B1", "B2") else "descriptive"
    res[name] = row
    print(f"\n{name} {state} on {'random long r_d' if ser == 'r' else 'EDGE adj e_d'} → {row['verdict']}")
    for wn in ("MINE", "VERIFY"):
        x = row[wn]
        print(f"  {wn:6s} Δ {x['diff']:+.2f} [{x['ci'][0]:+.2f},{x['ci'][1]:+.2f}] · state {x['mean_state']:+.2f} (n {x['n_state']}, {x['spells']} spells, {x['share']:.0%}) vs other {x['mean_other']:+.2f} · years {x['years']}")
json.dump(dict(seal=SEAL, results=res), open(f"{H}/RESULT.json", "w"), indent=1, default=str)
