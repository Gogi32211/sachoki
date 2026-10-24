"""HUMP_DN_V1 — fast vs slow fall: days a decline needed to reach −30 % (k=2). See spec.json. Research only."""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import numpy as np, pandas as pd
from numba import njit
from common import Book, ci_mean, ci_diff, window, MINE, VERIFY, log

LVL = 97.5
Bk = Book(); rng = Bk.rng; D = Bk.D; n = Bk.n; tk = Bk.tk; c = Bk.c
start = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]
pos_in = np.arange(n) - np.repeat(start, np.diff(np.r_[start, n]))
y = np.log(np.where(c > 0, c, np.nan))

# velocity: slope at the last bar of a 20-bar least-squares quadratic (same algebra as CURVE_V1)
N = 20; i = np.arange(N, dtype=float); Q, Rm = np.linalg.qr(np.vstack([np.ones(N), i, i * i]).T)
yy = np.nan_to_num(y)
p = [np.convolve(yy, Q[::-1, k], "full")[:n] for k in range(3)]
b2 = p[2] / Rm[2, 2]; b1 = (p[1] - Rm[1, 2] * b2) / Rm[1, 1]
v = b1 + 2 * b2 * (N - 1)
bad = (pos_in < N - 1) | (np.convolve(np.isnan(y).astype(float), np.ones(N), "full")[:n] > 0)
v[bad] = np.nan
log("velocity done")


@njit(cache=False)
def episodes(v, y, ok, pos_in, th):
    """first ok bar per v<0 episode with ln-change <= th → (t, s)."""
    T = np.empty(len(v), np.int64); S = np.empty(len(v), np.int64); m = 0
    s = -1; done = False
    for t in range(len(v)):
        if pos_in[t] == 0:
            s = -1; done = False
        if v[t] < 0:
            if s < 0:
                s = t; done = False
            if not done and ok[t] and y[t] - y[s] <= th:
                T[m] = t; S[m] = s; m += 1; done = True
        else:
            s = -1; done = False
    return T[:m], S[:m]


@njit(cache=False)
def round_trip(c, t_idx, s_idx, ends_of, horizon):
    out = np.full(len(t_idx), np.nan)
    for k in range(len(t_idx)):
        t = t_idx[k]; s = s_idx[k]
        if t + horizon >= ends_of[t]:
            continue
        r = 0.0
        for q in range(t + 1, t + horizon + 1):
            if c[q] >= c[s]:
                r = 1.0; break
        out[k] = r
    return out


t_ix, s_ix = episodes(np.nan_to_num(v, nan=1.0), np.nan_to_num(y), Bk.ok, pos_in, np.log(0.7))
days = t_ix - s_ix + 1
E = pd.DataFrame({"t": t_ix, "s": s_ix, "days": days, "d": D[t_ix], "band": Bk.band[t_ix], "aq": Bk.aq(t_ix)})
E["adj"] = Bk.adj(t_ix); E["ret"] = Bk.ret(t_ix)
E["rt"] = round_trip(c, t_ix, s_ix, Bk.ends_of, 120)
log("episodes", len(E))
Mn = E[window(E.d.to_numpy(), MINE)]
p33, p67 = float(np.percentile(Mn.days, 33)), float(np.percentile(Mn.days, 67))
E["grp"] = np.where(E.days <= p33, "FAST", np.where(E.days >= p67, "SLOW", "MID"))
res = {"seal": SEAL, "n_episodes": len(E), "days_p33": p33, "days_p67": p67}

# H1
out = {}
for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
    m = window(E.d.to_numpy(), w); f = m & (E.grp == "FAST").to_numpy(); s_ = m & (E.grp == "SLOW").to_numpy()
    x, d = E.adj.to_numpy(), E.d.to_numpy()
    out[nm] = dict(diff_ci=ci_diff(rng, x[f], d[f], x[s_], d[s_], LVL if nm == "VERIFY" else 95),
                   fast=ci_mean(rng, x[f], d[f]) + [int(f.sum())], slow=ci_mean(rng, x[s_], d[s_]) + [int(s_.sum())])
mv = window(E.d.to_numpy(), VERIFY); y4 = E.d.to_numpy().astype("U4")
out["VERIFY_years"] = {yr: round(float(E.adj[mv & (y4 == yr) & (E.grp == "FAST")].mean() - E.adj[mv & (y4 == yr) & (E.grp == "SLOW")].mean()), 3)
                       for yr in ("2024", "2025", "2026")}
v_ = out["VERIFY"]["diff_ci"]
out["verdict"] = dict(PASS=bool(v_[1] > 0 and out["MINE"]["diff_ci"][0] > 0 and sum(z > 0 for z in out["VERIFY_years"].values()) >= 2), side=">")
res["H1"] = out


# H2 — ATR-stratified round-trip difference, day-clustered bootstrap
def strat_diff(sub):
    vals = []
    for q in range(5):
        a = sub[(sub.aq == q) & (sub.grp == "FAST")].rt; b = sub[(sub.aq == q) & (sub.grp == "SLOW")].rt
        if len(a) >= 10 and len(b) >= 10:
            vals.append(a.mean() - b.mean())
    return float(np.mean(vals)) if vals else np.nan


def boot_strat(sub, nb=2000, lvl=95):
    days_u = sub.d.unique(); idx = {d_: np.flatnonzero(sub.d.to_numpy() == d_) for d_ in days_u}
    pt = strat_diff(sub); bs = []
    for _ in range(nb):
        pick = rng.choice(days_u, len(days_u), replace=True)
        bs.append(strat_diff(sub.iloc[np.concatenate([idx[d_] for d_ in pick])]))
    a_ = (100 - lvl) / 2
    return [round(pt, 4), *np.round(np.nanpercentile(bs, [a_, 100 - a_]), 4)]


R2 = E[E.rt.notna()].reset_index(drop=True)
out = {}
for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
    sub = R2[window(R2.d.to_numpy(), w)]
    out[nm] = dict(strat_diff_ci=boot_strat(sub, lvl=LVL if nm == "VERIFY" else 95),
                   raw={g_: [round(float(sub[sub.grp == g_].rt.mean()), 4), int((sub.grp == g_).sum())] for g_ in ("FAST", "MID", "SLOW")})
mv = window(R2.d.to_numpy(), VERIFY); y4 = R2.d.to_numpy().astype("U4")
out["VERIFY_years"] = {yr: round(strat_diff(R2[mv & (y4 == yr)]), 4) for yr in ("2024", "2025", "2026") if (mv & (y4 == yr)).sum() > 50}
v_ = out["VERIFY"]["strat_diff_ci"]
out["verdict"] = dict(PASS=bool(v_[1] > 0 and out["MINE"]["strat_diff_ci"][0] > 0 and sum(z > 0 for z in out["VERIFY_years"].values()) >= 2), side=">")
res["H2"] = out
log("H1 H2 done")

# descriptive
V = E[E.d >= VERIFY[0]]
q = np.percentile(Mn.days, np.arange(10, 100, 10)); dec = np.digitize(V.days, q) + 1
res["by_days_decile_verify"] = {int(k): dict(days=f"{int(V.days[dec == k].min())}-{int(V.days[dec == k].max())}", n=int((dec == k).sum()),
                                              adj=round(float(V.adj[dec == k].mean()), 2), median_ret=round(float(V.ret[dec == k].median()), 2),
                                              round_trip=round(float(V.rt[dec == k].mean()), 3) if V.rt[dec == k].notna().any() else None)
                                for k in range(1, 11)}
res["H1_bands_verify"] = {lab: [round(float(V[(V.band == b) & (V.grp == "FAST")].adj.mean()), 2), round(float(V[(V.band == b) & (V.grp == "SLOW")].adj.mean()), 2)]
                          for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}
import duckdb
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
_a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
_V = _a.execute(f"""SELECT ticker, volume FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); _a.close()
assert len(_V) == n
_vs = pd.Series(_V.volume.to_numpy(float)); _g = _vs.groupby(_V.ticker.to_numpy(), sort=False)
_rel = (_vs / _g.transform(lambda s: s.shift(1).rolling(20, min_periods=20).mean())).to_numpy()
_mx = pd.Series(_rel).groupby(_V.ticker.to_numpy(), sort=False).transform(lambda s: s.rolling(20, min_periods=1).max()).to_numpy()
E["capvol"] = _mx[E.t.to_numpy()] >= 3
V = E[E.d >= VERIFY[0]]
res["FAST_by_capitulation_volume_verify"] = {lab: dict(n=int(len(s_)), adj=round(float(s_.adj.mean()), 2), recovery=round(float(s_.rt.mean()), 3) if s_.rt.notna().any() else None,
                                                       median_ret=round(float(s_.ret.median()), 2))
                                             for lab, s_ in (("vol>=3x", V[(V.grp == "FAST") & V.capvol]), ("vol<3x", V[(V.grp == "FAST") & ~V.capvol]))}
print("## FAST by capitulation volume", res["FAST_by_capitulation_volume_verify"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps({k: res[k] for k in ("n_episodes", "days_p33", "days_p67")}))
for t_ in ("H1", "H2"):
    print(f"\n## {t_} {res[t_]['verdict']}")
    for k_, v2 in res[t_].items():
        if k_ != "verdict": print(f"   {k_}: {v2}")
print("\n## by days-to-+30% decile (VERIFY)"); [print("  ", k, v2) for k, v2 in res["by_days_decile_verify"].items()]
print("## H1 bands FAST/SLOW", res["H1_bands_verify"])
