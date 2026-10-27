"""SAME_BAR_CONFLUENCE_V1 — distinct edge families on one ticker-day, Protocol v2 (spec.json).
usage: backend/.venv/bin/python research_out/same_bar_conf_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
import numpy as np, pandas as pd
from numba import njit
from scipy.stats import spearmanr
from book2 import Book2

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
AF, AC, AG = 0.05 / 3, 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + 3), 0.05 / (FZ["GLOBAL_LEDGER_K"] + 3); NB, MB = 5000, 20
FAM = SP["families (label prefix → family, first match wins; fires of the gates_hist frame)"]
EXC = FAM.pop("EXCLUDED (meta counts)"); RULES = [(p, f) for f, ps in FAM.items() for p in ps]


def family(label):
    if any(label.startswith(p) for p in EXC): return None
    for p, f in RULES:
        if label.startswith(p): return f
    return "UNMAPPED"


@njit(cache=False)
def barrier(o, h, l, atrp, idx, ends_of):
    out = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 21 > jend: continue
        e = o[b + 1]; w = 3.0 * atrp[b]
        if not (e > 0) or not (w == w): continue
        up = e * (1 + w); dn = e * (1 - w); r = 0.0
        for q in range(b + 1, b + 21):
            if l[q] <= dn: r = 0.0; break
            if h[q] >= up: r = 100.0; break
        out[k] = r
    return out


def block_W(nd, seed):
    rng = np.random.default_rng(seed); out = np.zeros((NB, nd))
    for bb in range(NB):
        i = 0
        while i < nd:
            s0 = rng.integers(nd); L = rng.geometric(1 / MB); kk = min(L, nd - i); np.add.at(out[bb], (s0 + np.arange(kk)) % nd, 1.0); i += kk
    return out


Bk = Book2(seed=20261201, first="2004-01-02", last="2020-12-31"); el = np.flatnonzero(Bk.ok).astype(np.int64)
br = barrier(Bk.o, Bk.h, Bk.l, Bk.atrp, el, Bk.ends_of)
cm = pd.Series(br).groupby(pd.MultiIndex.from_arrays([Bk.D[el], Bk.band[el], Bk.aq(el)])).transform("mean").to_numpy()
BAR = np.full(Bk.n, np.nan); BAR[el] = br - cm; log("barrier ready, base hit", round(float(np.nanmean(br)), 2))
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
GF = pd.read_parquet(f"{RO}/phase2_hist_v1/gates_hist.parquet", columns=["setup", "ticker", "d"])
GF["fam"] = GF.setup.map({s: family(s) for s in GF.setup.unique()}); unm = sorted(GF.setup[GF.fam == "UNMAPPED"].unique())
GF = GF[GF.fam.notna() & (GF.fam != "UNMAPPED")]
GF["i"] = pos.reindex(pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy(); GF = GF[GF.i.notna()].copy(); GF["i"] = GF.i.astype(np.int64)
GF = GF[Bk.ok[GF.i.to_numpy()]]
TD = GF.groupby("i").fam.nunique().rename("N").reset_index(); FD = GF[["i", "fam"]].drop_duplicates().merge(TD, on="i")
he = Bk.horizon_end
def win(ix):
    ix = np.asarray(ix, np.int64); return np.where((Bk.D[ix] >= W["MINE"][0]) & (he[ix] <= W["MINE"][1]), "M",
                                                   np.where((Bk.D[ix] >= W["VERIFY"][0]) & (he[ix] <= W["VERIFY"][1]), "V", ""))
TD["win"] = win(TD.i); FD["win"] = win(FD.i); TD = TD[TD.win != ""]; FD = FD[FD.win != ""]
for X in (TD, FD):
    X["A2"] = Bk.A2[X.i.to_numpy()]; X["BAR"] = BAR[X.i.to_numpy()]; X["d"] = Bk.D[X.i.to_numpy()]; X["y"] = X.d.str[:4]; X["tk"] = Bk.tk[X.i.to_numpy()]
TD["Nb"] = TD.N.clip(upper=4)
log("ticker-days", len(TD), "unmapped labels", unm, "N share", (TD.Nb.value_counts(normalize=True).sort_index().round(4)).to_dict())
R = {"seal": SEAL, "unmapped": unm, "alphas": {"family": AF, "confirmatory_ledger": AC, "global_ledger": AG},
     "N_share": TD.Nb.value_counts(normalize=True).sort_index().round(4).to_dict(), "ladder": {}, "tests": {}}
for oc in ("A2", "BAR"):
    for w in ("M", "V"):
        g = TD[TD.win == w].groupby("Nb")[oc].agg(["mean", "size"]); R["ladder"][f"{oc}_{w}"] = g.round(3).to_dict("index")
        R["ladder"][f"{oc}_{w}_spearman"] = round(float(spearmanr(g.index, g["mean"]).statistic), 3)


def contrast(name, hi, lo, thr, seed):
    """hi / lo: DataFrames with columns x, d, y, tk, win (lo may be per-family matched via weights)."""
    V = pd.concat([hi[hi.win == "V"].assign(g=1), lo[lo.win == "V"].assign(g=0)]); V = V[np.isfinite(V.x)]
    days = np.unique(V.d); di = np.searchsorted(days, V.d.to_numpy()); BW = block_W(len(days), seed)
    S1 = np.bincount(di[V.g == 1], V.x[V.g == 1], len(days)); N1 = np.bincount(di[V.g == 1], None, len(days)).astype(float)
    S0 = np.bincount(di[V.g == 0], V.x[V.g == 0], len(days)); N0 = np.bincount(di[V.g == 0], None, len(days)).astype(float)
    est = S1.sum() / N1.sum() - S0.sum() / N0.sum(); bb = (BW @ S1) / (BW @ N1) - (BW @ S0) / (BW @ N0)
    both = pd.concat([hi.assign(g=1), lo.assign(g=0)]); both = both[np.isfinite(both.x)]
    yy = both.groupby(["y", "g"]).x.mean().unstack(); yy = (yy[1] - yy[0]).dropna()
    mine = float(both[(both.win == "M") & (both.g == 1)].x.mean() - both[(both.win == "M") & (both.g == 0)].x.mean())
    vy = yy[(yy.index >= "2013") & (yy.index <= "2020")]; pp = vy.clip(lower=0); share = float(pp.max() / pp.sum()) if pp.sum() > 0 else 1.0
    hv = V[V.g == 1]
    rec = {"verify": round(float(est), 3), "mine": round(mine, 3), "block_bound_family": round(float(np.nanpercentile(bb, 100 * AF)), 3),
           "block_bound_95": round(float(np.nanpercentile(bb, 5)), 3), "clears_confirmatory": bool(np.nanpercentile(bb, 100 * AC) > 0),
           "years_pos_2004_2020": f"{int((yy > 0).sum())}/{len(yy)}", "worst_year": round(float(yy.min()), 3), "max_verify_year_share": round(share, 3),
           "hi_days_verify": int(hv.d.nunique()), "hi_tickers_verify": int(hv.tk.nunique()), "n_hi_verify": int(len(hv)), "n_lo_verify": int((V.g == 0).sum()),
           "years": yy.round(2).to_dict()}
    ok = (est >= thr and rec["block_bound_family"] > 0 and mine > 0 and int((yy > 0).sum()) >= 12 and rec["hi_days_verify"] >= 200
          and rec["hi_tickers_verify"] >= 100 and share <= 0.25)
    rec["verdict"] = "PASS" if ok else ("WEAK" if (est >= thr / 2 and rec["block_bound_95"] > 0) else "FAIL")
    R["tests"][name] = rec; log(name, {k: v for k, v in rec.items() if k != "years"})


mk = lambda X, col: X.assign(x=X[col])[["x", "d", "y", "tk", "win"]]
contrast("T1_ladder_A2", mk(TD[TD.Nb == 4], "A2"), mk(TD[TD.Nb == 1], "A2"), 0.5, 20261201)
# T2: within family — per family (with >= 2 OTHER families) − (alone), averaged with weights = VERIFY 'with' counts
W2 = FD[FD.N >= 3]; A1 = FD[FD.N == 1]; fams = [f for f in sorted(W2.fam.unique()) if (W2.fam == f).sum() >= 30 and (A1.fam == f).sum() >= 30]
pf = {}
def t2(sub_w, sub_a, BWd=None, days=None):
    num = 0.0; den = 0.0
    for f in fams:
        gw, ga = sub_w[sub_w.fam == f], sub_a[sub_a.fam == f]
        if len(gw) == 0 or len(ga) == 0: continue
        num += len(gw) * (gw.A2.mean() - ga.A2.mean()); den += len(gw)
    return num / den if den else np.nan
Vw, Va = W2[(W2.win == "V") & np.isfinite(W2.A2)], A1[(A1.win == "V") & np.isfinite(A1.A2)]
for f in fams:
    gv, av = Vw[Vw.fam == f], Va[Va.fam == f]; pf[f] = {"with": round(float(gv.A2.mean()), 3), "alone": round(float(av.A2.mean()), 3), "n_with_V": len(gv)}
days = np.unique(np.r_[Vw.d.to_numpy(), Va.d.to_numpy()]); BW = block_W(len(days), 20261211); nf = len(fams)
def tabs(X):
    di = np.searchsorted(days, X.d.to_numpy()); fi = np.searchsorted(fams, X.fam.to_numpy())
    S = np.zeros((len(days), nf)); N = np.zeros((len(days), nf)); np.add.at(S, (di, fi), X.A2.to_numpy()); np.add.at(N, (di, fi), 1.0); return S, N
Sw, Nw = tabs(Vw); Sa, Na = tabs(Va); wts = Nw.sum(0)
def stat(wd):
    with np.errstate(invalid="ignore", divide="ignore"):
        dlt = (wd @ Sw) / (wd @ Nw) - (wd @ Sa) / (wd @ Na)
    ok = np.isfinite(dlt); return float((wts[ok] * dlt[ok]).sum() / wts[ok].sum())
est = stat(np.ones(len(days))); bb = np.array([stat(w) for w in BW])
yrs = {}
for yv in sorted(FD.y.unique()):
    yrs[yv] = t2(W2[(W2.y == yv) & np.isfinite(W2.A2)], A1[(A1.y == yv) & np.isfinite(A1.A2)])
yy = pd.Series(yrs).dropna(); mine = t2(W2[(W2.win == "M") & np.isfinite(W2.A2)], A1[(A1.win == "M") & np.isfinite(A1.A2)])
vy = yy[(yy.index >= "2013") & (yy.index <= "2020")]; pp = vy.clip(lower=0); share = float(pp.max() / pp.sum()) if pp.sum() > 0 else 1.0
rec = {"verify": round(est, 3), "mine": round(float(mine), 3), "block_bound_family": round(float(np.nanpercentile(bb, 100 * AF)), 3),
       "block_bound_95": round(float(np.nanpercentile(bb, 5)), 3), "clears_confirmatory": bool(np.nanpercentile(bb, 100 * AC) > 0),
       "years_pos_2004_2020": f"{int((yy > 0).sum())}/{len(yy)}", "worst_year": round(float(yy.min()), 3), "max_verify_year_share": round(share, 3),
       "hi_days_verify": int(Vw.d.nunique()), "hi_tickers_verify": int(Vw.tk.nunique()), "families": fams, "years": yy.round(2).to_dict()}
ok = (est >= 0.5 and rec["block_bound_family"] > 0 and mine > 0 and int((yy > 0).sum()) >= 12 and rec["hi_days_verify"] >= 200 and rec["hi_tickers_verify"] >= 100 and share <= 0.25)
rec["verdict"] = "PASS" if ok else ("WEAK" if (est >= 0.25 and rec["block_bound_95"] > 0) else "FAIL")
R["tests"]["T2_within_family_A2"] = rec; R["per_family_verify"] = pf; log("T2_within_family_A2", {k: v for k, v in rec.items() if k != "years"})
contrast("T3_ladder_BAR", mk(TD[TD.Nb == 4], "BAR"), mk(TD[TD.Nb == 1], "BAR"), 3.0, 20261221)
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
log("ladder", {k: v for k, v in R["ladder"].items()}); log("done", {k: v["verdict"] for k, v in R["tests"].items()})
