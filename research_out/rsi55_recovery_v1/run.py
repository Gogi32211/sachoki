"""RSI55_RECOVERY_V1 — Edge fires in the RSI 50-60 zone after a lower 5-day RSI, within setup, Protocol v2 (spec.json).
usage: backend/.venv/bin/python research_out/rsi55_recovery_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
import numpy as np, pandas as pd
from book2 import Book2

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
AF, AC = 0.05 / 3, 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + 3); NB, MB = 5000, 20

Bk = Book2(seed=20261203, first="2004-01-02", last="2020-12-31")
rsi = Bk.rsi; tk = Bk.tk; n = Bk.n
prev = np.full((5, n), np.nan)
for k in range(1, 6):
    sh = np.r_[np.full(k, np.nan), rsi[:-k]]; sh[~np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]] = np.nan; prev[k - 1] = sh
mn5 = np.nanmin(np.where(np.isnan(prev).all(0), np.inf, prev), axis=0); mn5[np.isinf(mn5)] = np.nan
argmn = np.where(np.isnan(prev).all(0), -1, np.nanargmin(np.where(np.isnan(prev), np.inf, prev), axis=0) + 1)   # days ago of the minimum
zone = (rsi >= 50) & (rsi <= 60) & np.isfinite(mn5) & (np.isnan(prev).sum(0) == 0)
GRP = np.full(n, "", dtype=object); GRP[zone & (mn5 < 40)] = "R1"; GRP[zone & (mn5 >= 40) & (mn5 < 50)] = "R2"; GRP[zone & (mn5 >= 50)] = "FLAT"
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
F = pd.read_parquet(f"{RO}/phase2_hist_v1/gates_hist.parquet", columns=["setup", "ticker", "d"])
F["i"] = pos.reindex(pd.MultiIndex.from_arrays([F.ticker, F.d])).to_numpy(); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]]; ix = F.i.to_numpy(); F["x"] = Bk.A2[ix]; F["g"] = GRP[ix]; F["ago"] = argmn[ix]; F["band"] = Bk.band[ix]
F = F[np.isfinite(F.x)].reset_index(drop=True); ix = F.i.to_numpy(); he = Bk.horizon_end[ix]; D = Bk.D[ix]
F["win"] = np.where((D >= W["MINE"][0]) & (he <= W["MINE"][1]), "M", np.where((D >= W["VERIFY"][0]) & (he <= W["VERIFY"][1]), "V", ""))
F = F[F.win != ""].reset_index(drop=True); F["d"] = Bk.D[F.i.to_numpy()]; F["y"] = F.d.str[:4]
log("fires", F.win.value_counts().to_dict(), "groups", F.g.value_counts().to_dict())


def tables(X, on, days):
    sc, si = np.unique(X.setup.to_numpy(), return_inverse=True); cid = si * 2 + on.astype(int); di = np.searchsorted(days, X.d.to_numpy())
    S = np.zeros((len(days), 2 * len(sc))); N = np.zeros_like(S); np.add.at(S, (di, cid), X.x.to_numpy()); np.add.at(N, (di, cid), 1.0); return S, N


def stat(S, N, w):
    s_ = w @ S; n_ = w @ N
    with np.errstate(invalid="ignore", divide="ignore"):
        mm = (s_ / n_).reshape(-1, 2); non = n_.reshape(-1, 2)[:, 1]
    ok = np.isfinite(mm).all(1) & (non > 0)
    return float((non[ok] * (mm[ok, 1] - mm[ok, 0])).sum() / non[ok].sum()) if ok.any() else np.nan


def keep_setups(X, on):
    c = pd.DataFrame({"s": X.setup.to_numpy(), "on": on}).groupby(["s", "on"]).size().unstack(fill_value=0)
    good = set(c.index[(c.get(True, 0) >= 20) & (c.get(False, 0) >= 20)]); m = X.setup.isin(good).to_numpy(); return X[m], on[m]


def block_W(nd, seed):
    rng = np.random.default_rng(seed); out = np.zeros((NB, nd))
    for b in range(NB):
        i = 0
        while i < nd:
            s0 = rng.integers(nd); L = rng.geometric(1 / MB); kk = min(L, nd - i); np.add.at(out[b], (s0 + np.arange(kk)) % nd, 1.0); i += kk
    return out


TESTS = {"T1": (F.g.isin(["R1", "FLAT"]), F.g == "R1"), "T2": (F.g.isin(["R2", "FLAT"]), F.g == "R2"), "T3": (F.g.notna(), F.g == "R1")}
R = {"seal": SEAL, "group_means": {}, "tests": {}}
for w in ("M", "V"):
    X = F[F.win == w]; R["group_means"][w] = {**X.groupby("g").x.mean().round(3).to_dict(), "ALL": round(float(X.x.mean()), 3)}
log("group means", R["group_means"])
for j, (nm, (pop, onm)) in enumerate(TESTS.items()):
    X = F[pop.to_numpy()]; on = onm.to_numpy()[pop.to_numpy()]; X, on = keep_setups(X, on)
    Vm = (X.win == "V").to_numpy(); XV, onV = X[Vm], on[Vm]; days = np.unique(XV.d); S, N = tables(XV, onV, days)
    est = stat(S, N, np.ones(len(days))); BW = block_W(len(days), 20261203 + j); bb = np.array([stat(S, N, w) for w in BW])
    Mm = (X.win == "M").to_numpy(); dM = np.unique(X.d[Mm]); SM, NM = tables(X[Mm], on[Mm], dM); mine = stat(SM, NM, np.ones(len(dM)))
    yrs = {}
    for yv in sorted(X.y.unique()):
        my = (X.y == yv).to_numpy(); dy = np.unique(X.d[my]); Sy, Ny = tables(X[my], on[my], dy); yrs[yv] = stat(Sy, Ny, np.ones(len(dy)))
    yy = pd.Series(yrs).dropna(); vy = yy[(yy.index >= "2013") & (yy.index <= "2020")]; pp = vy.clip(lower=0); share = float(pp.max() / pp.sum()) if pp.sum() > 0 else 1.0
    rec = {"verify": round(est, 3), "mine": round(mine, 3), "block_bound_family": round(float(np.nanpercentile(bb, 100 * AF)), 3),
           "block_bound_95": round(float(np.nanpercentile(bb, 5)), 3), "clears_confirmatory": bool(np.nanpercentile(bb, 100 * AC) > 0),
           "years_pos_2004_2020": f"{int((yy > 0).sum())}/{len(yy)}", "worst_year": round(float(yy.min()), 3), "max_verify_year_share": round(share, 3),
           "on_days_V": int(XV[onV].d.nunique()), "on_tickers_V": int(XV[onV].ticker.nunique()), "n_on_V": int(onV.sum()), "n_off_V": int((~onV).sum()),
           "setups": int(X.setup.nunique()), "years": yy.round(2).to_dict()}
    ok = (est >= 0.5 and rec["block_bound_family"] > 0 and mine > 0 and int((yy > 0).sum()) >= 12 and rec["on_days_V"] >= 200 and rec["on_tickers_V"] >= 100 and share <= 0.25)
    rec["verdict"] = "SUPPORTED" if ok else ("WEAK" if (est >= 0.25 and rec["block_bound_95"] > 0) else "NULL")
    R["tests"][nm] = rec; log(nm, {k: v for k, v in rec.items() if k != "years"})
V = F[F.win == "V"]
R["R1_by_days_ago"] = V[V.g == "R1"].assign(a=np.where(V[V.g == "R1"].ago <= 2, "1-2", "3-5")).groupby("a").x.agg(["mean", "size"]).round(3).to_dict("index")
R["R1_bands"] = V[V.g == "R1"].groupby("band").x.mean().round(3).to_dict()
ps = V[V.g.isin(["R1", "FLAT"])].groupby(["setup", "g"]).x.agg(["mean", "size"]).unstack("g")
ps = ps[(ps[("size", "R1")] >= 200)] if ("size", "R1") in ps.columns else ps.iloc[0:0]
R["per_setup_R1_vs_FLAT_verify"] = {s: {"R1": round(float(r[("mean", "R1")]), 3), "FLAT": round(float(r[("mean", "FLAT")]), 3), "n_R1": int(r[("size", "R1")])} for s, r in ps.iterrows()}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
log("R1 by days ago", R["R1_by_days_ago"], "bands", R["R1_bands"]); log("done", {k: v["verdict"] for k, v in R["tests"].items()})
