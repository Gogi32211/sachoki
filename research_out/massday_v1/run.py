"""MASSDAY_V1 — is a mass-fire day a market-timing signal? (k=3). See spec.json. Research only.
usage: backend/.venv/bin/python research_out/massday_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); R = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1")); sys.path.insert(0, os.path.join(R, "backend"))
import numpy as np, pandas as pd, duckdb
from common import Book, edge_fires, log, LAST
from studio.paths import db_path

NB, ALPHA_PCT, BLOCK = 5000, 100 * 0.05 / 3, 20
HS = (5, 10, 20, 60)
rng = np.random.default_rng(20261027); prng = np.random.default_rng(20261028)

Bk = Book(); D = Bk.D
cal = np.unique(D)
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
IX = {t: a.execute(f"""SELECT CAST(date AS VARCHAR)[:10] d, open o, close c FROM bars WHERE ticker='{t}'
        QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY date""").fetchdf().set_index("d")
      for t in ("SPY", "IWM")}
a.close()
cal = np.array([d for d in cal if d in IX["SPY"].index and d in IX["IWM"].index])
log("calendar", len(cal), cal[0], cal[-1])

# ── fire count, thresholds, mass / big-down days ──────────────────────────────────────────────────────────
F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F.drop_duplicates("i")
liqF = F[Bk.liq[F.i.to_numpy()]]
N = liqF.groupby("d").size().reindex(cal).fillna(0)
thr = N.shift(1).rolling(250, min_periods=120).quantile(0.9)
mass = (N >= thr) & thr.notna()
spy_c = IX["SPY"].c.reindex(cal); r1 = spy_c.pct_change()
thr_s = r1.shift(1).rolling(250, min_periods=120).quantile(0.1)
bigdn = (r1 <= thr_s) & thr_s.notna()


def fwd(t, h):
    o = IX[t].o.reindex(cal).to_numpy(); c = IX[t].c.reindex(cal).to_numpy()
    out = np.full(len(cal), np.nan)
    out[:-h] = (c[h:] / o[1:len(cal) - h + 1] - 1) * 100          # open[d+1] -> close[d+h]
    return pd.Series(out, index=cal)


FW = {(t, h): fwd(t, h) for t in ("IWM", "SPY") for h in HS}
okF = F[Bk.ok[F.i.to_numpy()]].copy(); okF["ret"] = Bk.ret(okF.i.to_numpy())
basket = okF.groupby("d").ret.mean().reindex(cal)
win = pd.Series((thr.notna() & (pd.Index(cal) <= LAST)).to_numpy(), index=cal) & FW[("IWM", 60)].notna()
log("window days", int(win.sum()), "mass", int((mass & win).sum()), "big-down", int((bigdn & win).sum()),
    "overlap", int((mass & bigdn & win).sum()))


def episodes(mask):
    ids = np.full(len(cal), -1); e = -1; last = -99
    for k, v in enumerate(mask.to_numpy()):
        if v:
            if k - last > 10: e += 1
            ids[k] = e; last = k
    return pd.Series(ids, index=cal)


EP_M = episodes(mass & win); EP_B = episodes(bigdn & ~mass & win)
log("mass episodes", int(EP_M.max() + 1), "| big-down-not-mass episodes", int(EP_B.max() + 1))


def boot_ep(v, ep):
    v = v.dropna(); ep = ep.reindex(v.index).to_numpy(); u = np.unique(ep)
    s = np.array([v.to_numpy()[ep == x].sum() for x in u]); w = np.array([(ep == x).sum() for x in u])
    I = rng.integers(0, len(u), (NB, len(u))); return s[I].sum(1) / w[I].sum(1)


def boot_block(v):
    x = v.dropna().to_numpy(); n = len(x); nb_ = int(np.ceil(n / BLOCK))
    st = rng.integers(0, max(1, n - BLOCK + 1), (NB, nb_))
    idx = (st[:, :, None] + np.arange(BLOCK)[None, None, :]).reshape(NB, -1)[:, :n]
    return x[idx].mean(1)


def best_ep_drop(v, ep):
    v = v.dropna(); e = ep.reindex(v.index)
    best = v.groupby(e).mean().idxmax(); return v[e != best], int(best)


def test(name, A, epA, Bset, mode_b, years=True, placebo=None):
    bA = boot_ep(A, epA); bB = boot_ep(Bset, mode_b) if isinstance(mode_b, pd.Series) else boot_block(Bset)
    d = bA - bB; pt = float(A.mean() - Bset.mean())
    res = dict(n_days_A=int(A.notna().sum()), n_ep_A=int(epA.reindex(A.dropna().index).nunique()), n_days_B=int(Bset.notna().sum()),
               mean_A=round(float(A.mean()), 3), mean_B=round(float(Bset.mean()), 3), diff=round(pt, 3),
               lb=round(float(np.percentile(d, ALPHA_PCT)), 3), ci95=np.round(np.percentile(d, [2.5, 97.5]), 3).tolist())
    Ad, be = best_ep_drop(A, epA); res["diff_drop_best_ep"] = round(float(Ad.mean() - Bset.mean()), 3); res["best_ep"] = be
    if years:
        yA, yB = pd.Index(A.index).str[:4], pd.Index(Bset.index).str[:4]
        res["years"] = {y: round(float(A[yA == y].mean() - Bset[yB == y].mean()), 3) for y in ("2022", "2023", "2024", "2025", "2026")
                        if (yA == y).any() and (yB == y).any()}
    if placebo is not None:
        res["placebo_p99"] = round(float(np.percentile(placebo, 99)), 3)
    log(name, json.dumps(res))
    return res


RES = {"seal": SEAL}
I20 = FW[("IWM", 20)]
Am = I20[mass & win]; All = I20[win]
# placebo for T1: same number of days per calendar year, drawn at random from that year's window days
yrs = pd.Index(cal).str[:4]; wm = (mass & win).to_numpy(); ww = win.to_numpy()
pl = []
for _ in range(2000):
    sel = []
    for y in np.unique(yrs[wm]):
        pool = np.flatnonzero(ww & (yrs == y)); k = int((wm & (yrs == y)).sum())
        sel.append(prng.choice(pool, k, replace=False))
    pl.append(float(np.nanmean(I20.to_numpy()[np.concatenate(sel)])))
t1 = test("T1", Am, EP_M, All, "block", placebo=pl)
t1["PASS"] = bool(t1["lb"] > 0 and t1["diff"] >= 1.0 and t1["mean_A"] > t1["placebo_p99"]
                  and sum(v > 0 for v in t1["years"].values()) >= 4 and t1["diff_drop_best_ep"] > 0)
RES["T1"] = t1
Bd = I20[bigdn & ~mass & win]
t2 = test("T2", Am, EP_M, Bd, EP_B)
t2["PASS"] = bool(t2["lb"] > 0 and t2["diff"] >= 1.0 and t2["diff_drop_best_ep"] > 0)
RES["T2"] = t2
Bm = basket[mass & win]; Bn = basket[~mass & win]
t3 = test("T3", Bm, EP_M, Bn, "block")
t3["PASS"] = bool(t3["lb"] > 0 and t3["diff"] >= 1.0 and sum(v > 0 for v in t3["years"].values()) >= 4 and t3["diff_drop_best_ep"] > 0)
RES["T3"] = t3

# ── descriptive ───────────────────────────────────────────────────────────────────────────────────────────
desc = {}
desc["horizons"] = {f"{t}_{h}": dict(mass=round(float(FW[(t, h)][mass & win].mean()), 3), all=round(float(FW[(t, h)][win].mean()), 3),
                                     bigdown_not_mass=round(float(FW[(t, h)][bigdn & ~mass & win].mean()), 3))
                    for t in ("IWM", "SPY") for h in HS}
desc["overlap"] = dict(mass=int((mass & win).sum()), bigdown=int((bigdn & win).sum()), both=int((mass & bigdn & win).sum()))
ep_rows = []
for e in range(int(EP_M.max() + 1)):
    ds = EP_M.index[EP_M == e]
    ep_rows.append(dict(ep=e, first=ds[0], days=len(ds), maxN=int(N[ds].max()), IWM20_first=round(float(I20[ds[0]]), 2),
                        SPY20_first=round(float(FW[("SPY", 20)][ds[0]]), 2), IWM20_mean=round(float(I20[ds].mean()), 2)))
desc["episodes"] = ep_rows
spy_ema = spy_c.ewm(span=200, adjust=False).mean(); above = (spy_c > spy_ema)
desc["regime"] = {lab: dict(n=int((mass & win & m_).sum()), IWM20_mass=round(float(I20[mass & win & m_].mean()), 3),
                            IWM20_all=round(float(I20[win & m_].mean()), 3)) for lab, m_ in (("SPY>EMA200", above), ("SPY<EMA200", ~above))}
pct = N.rolling(251, min_periods=121).apply(lambda s: (s.iloc[:-1] < s.iloc[-1]).mean(), raw=False)
dec = pd.cut(pct[win], np.linspace(0, 1, 11), include_lowest=True, labels=False)
desc["decile_curve_IWM20"] = {int(k): dict(n=int(v.size), mean=round(float(v.mean()), 3)) for k, v in I20[win].groupby(dec)}
RES["descriptive"] = desc
p = {k: RES[k]["PASS"] for k in ("T1", "T2", "T3")}
RES["passes"] = p
RES["verdict"] = ("FORWARD_CANDIDATE" if p["T1"] and p["T2"] else
                  "WATCH" if (p["T1"] or p["T3"] or any(RES[k]["diff"] >= 1.0 and RES[k]["lb"] <= 0 for k in ("T1", "T2", "T3"))) else "NULL")
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps({"verdict": RES["verdict"], "passes": p}, indent=1))
print(json.dumps(desc["horizons"], indent=1)); print(json.dumps(desc["regime"])); print(json.dumps(desc["decile_curve_IWM20"]))
for r_ in ep_rows: print(r_)
