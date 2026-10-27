"""SHOCK_FAILURE_REPLICATION_V1 — 2021-26 out-of-era replication of SHOCK_ACCEPT_V1 + the Edge-board veto question (spec.json).
usage: backend/.venv/bin/python research_out/shock_failure_repl_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
import numpy as np, pandas as pd, duckdb
from common import Book, S_, FIRST, LAST, U
from book2 import trail_v2

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
GP = f"{RO}/phase2_hist_v1/gates_prod.parquet"; assert hashlib.sha256(open(GP, "rb").read()).hexdigest()[:16] == "b42671e0bc031384"
K = 3; AF = 0.05 / K; NB, MB = 5000, 20

BP = Book(seed=20261212); n = BP.n; tk = BP.tk; D = BP.D
V = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True).execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, volume
    FROM bars WHERE universe <> 'index' AND date >= DATE '2021-06-01' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf()
assert len(V) == n and (V.ticker.to_numpy() == tk).all() and (V.d.to_numpy() == D).all()
vol = V.volume.to_numpy(float); av = BP.B.av.to_numpy(float); atr = BP.B.atr.to_numpy(float); o, h, l, c = BP.o, BP.h, BP.l, BP.c
el = np.flatnonzero(BP.ok); r2, _ = trail_v2(o, h, l, c, BP.atrp, el.astype(np.int64), BP.ends_of, S_); R2 = np.full(n, np.nan); R2[el] = r2 * 100
C = pd.DataFrame({"d": D[el], "b": BP.band[el], "q": BP.aq(el), "r": R2[el]}); cm = C.groupby(["d", "b", "q"]).r.mean()
A2 = np.full(n, np.nan); A2[el] = R2[el] - cm.reindex(pd.MultiIndex.from_arrays([D[el], BP.band[el], BP.aq(el)])).to_numpy()
log("A2 ready", int(np.isfinite(A2).sum()))


def sh(a, k):
    out = np.full(n, np.nan)
    if k > 0: out[:n-k] = a[k:]; bad = np.r_[tk[k:] != tk[:-k], np.ones(k, bool)]
    else: k_ = -k; out[k_:] = a[:n-k_]; bad = np.r_[np.ones(k_, bool), tk[k_:] != tk[:-k_]]
    out[bad] = np.nan; return out


pc, patr, pav, nc = sh(c, -1), sh(atr, -1), sh(av, -1), sh(c, 1); rg = h - l
with np.errstate(invalid="ignore", divide="ignore"):
    shock = ((c - pc) >= 1.5 * patr) & (rg > 0) & ((c - l) / rg >= 0.75) & (vol >= 2 * pav) & np.isfinite(nc)
t = np.flatnonzero(shock); size = (c[t] - pc[t]) / patr[t]; mid = (h[t] + l[t]) / 2
rej = nc[t] < mid; hard = nc[t] <= l[t] + 0.25 * rg[t]; xacc = (size >= 3) & ~rej
E = pd.DataFrame({"ev": t + 1, "rej": rej, "hard": hard, "xacc": xacc, "size": size}); E["A"] = A2[E.ev]; E["ret"] = R2[E.ev]
E = E[np.isfinite(E.A)].reset_index(drop=True); E["d"] = D[E.ev]; E["tk"] = tk[E.ev]; E["y"] = E.d.str[:4]; E["band"] = np.array(["$8-21", "$21-89", "$89+"])[BP.band[E.ev]]
log("shock events", len(E), "rej", int(E.rej.sum()), "xacc", int(E.xacc.sum()))


def block_W(nd, seed):
    rng = np.random.default_rng(seed); out = np.zeros((NB, nd))
    for b in range(NB):
        i = 0
        while i < nd:
            s0 = rng.integers(nd); Lb = rng.geometric(1 / MB); kk = min(Lb, nd - i); np.add.at(out[b], (s0 + np.arange(kk)) % nd, 1.0); i += kk
    return out


def verdict(name, est, bb, yy, side, n_days, n_tk, extra):
    full = yy[(yy.index >= "2022") & (yy.index <= "2026")]; pp = (side * full).clip(lower=0); share = float(pp.max() / pp.sum()) if pp.sum() > 0 else 1.0
    q = lambda a: float(np.nanpercentile(bb, 100 * a if side > 0 else 100 * (1 - a)))
    rec = {"estimate": round(float(est), 3), "side": side, "block_bound_family": round(q(AF), 3), "block_bound_95": round(q(0.05), 3),
           "years_claimed_sign_2022_2026": f"{int((side * full > 0).sum())}/{len(full)}", "max_year_share": round(share, 3), "event_days": n_days, "tickers": n_tk,
           "years": yy.round(2).to_dict(), **extra}
    ok = side * est >= 0.5 and side * rec["block_bound_family"] > 0 and int((side * full > 0).sum()) >= 4 and n_days >= 200 and n_tk >= 100 and share <= 0.40
    rec["verdict"] = "PASS" if ok else ("WEAK" if (side * est >= 0.25 and side * rec["block_bound_95"] > 0) else "FAIL")
    log(name, {k: v for k, v in rec.items() if k != "years"}); return rec


def one_sample(name, df, side, seed):
    days = np.unique(df.d); di = np.searchsorted(days, df.d.to_numpy()); S1 = np.bincount(di, df.A.to_numpy(), len(days)); N1 = np.bincount(di, None, len(days)).astype(float)
    BW = block_W(len(days), seed); bb = (BW @ S1) / (BW @ N1)
    return verdict(name, S1.sum() / N1.sum(), bb, df.groupby("y").A.mean(), side, len(days), int(df.tk.nunique()), {"n": int(len(df))})


R = {"seal": SEAL, "label": SP["status_label"], "tests": {}}
R["tests"]["H1"] = one_sample("H1 rejected shock", E[E.rej], -1, 20261212)
R["tests"]["H2"] = one_sample("H2 >=3 ATR accepted (post-hoc)", E[E.xacc], +1, 20261222)

# H3 — Edge-board fires within r .. r+4 after a rejected shock, within-setup contrast
ctx = np.zeros(n, bool)
for r in E.loc[E.rej, "ev"].to_numpy():
    for k in range(5):
        if r + k < n and tk[r + k] == tk[r]: ctx[r + k] = True
PF = pd.read_parquet(GP, columns=["setup", "ticker", "d"]); ip = BP.index_of(PF.ticker, PF.d); PF = PF[~np.isnan(ip)].copy(); PF["i"] = ip[~np.isnan(ip)].astype(np.int64)
PF["x"] = A2[PF.i.to_numpy()]; PF = PF[np.isfinite(PF.x)].copy(); PF["on"] = ctx[PF.i.to_numpy()]; PF["y"] = PF.d.str[:4]
cnt = PF.groupby(["setup", "on"]).size().unstack(fill_value=0); good = cnt.index[(cnt.get(True, 0) >= 20) & (cnt.get(False, 0) >= 20)]; PF = PF[PF.setup.isin(good)].reset_index(drop=True)
log("H3 fires", len(PF), "on", int(PF.on.sum()), "setups kept", len(good))


def strat_tables(X, days):
    sc, si = np.unique(X.setup.to_numpy(), return_inverse=True); cid = si * 2 + X.on.to_numpy().astype(int); di = np.searchsorted(days, X.d.to_numpy())
    S = np.zeros((len(days), 2 * len(sc))); N = np.zeros_like(S); np.add.at(S, (di, cid), X.x.to_numpy()); np.add.at(N, (di, cid), 1.0); return S, N


def strat_stat(S, N, w):
    s_ = w @ S; n_ = w @ N
    with np.errstate(invalid="ignore", divide="ignore"):
        mm = (s_ / n_).reshape(-1, 2); non = n_.reshape(-1, 2)[:, 1]
    ok = np.isfinite(mm).all(1) & (non > 0)
    return float((non[ok] * (mm[ok, 1] - mm[ok, 0])).sum() / non[ok].sum()) if ok.any() else np.nan


days = np.unique(PF.d); S, N = strat_tables(PF, days); est = strat_stat(S, N, np.ones(len(days))); BW = block_W(len(days), 20261232)
bb = np.array([strat_stat(S, N, w) for w in BW]); yy = {}
for yv in sorted(PF.y.unique()):
    Xy = PF[PF.y == yv]; dy = np.unique(Xy.d); Sy, Ny = strat_tables(Xy, dy); yy[yv] = strat_stat(Sy, Ny, np.ones(len(dy)))
on = PF[PF.on]
R["tests"]["H3"] = verdict("H3 fires after rejected shock - same setups without", est, bb, pd.Series(yy).dropna(), -1, int(on.d.nunique()), int(on.ticker.nunique()),
                           {"fires_on": int(len(on)), "fires_off": int((~PF.on).sum()), "setups": int(len(good))})

R["descriptive"] = {
    "groups": {g: {"n": int(m.sum()), "A2": round(float(E.A[m].mean()), 3), "ret": round(float(E.ret[m].mean()), 3), "median": round(float(E.ret[m].median()), 3),
                   "win_%": round(float((E.ret[m] > 0).mean() * 100), 1)} for g, m in (("REJ", E.rej), ("HARD", E.hard), ("ACC", ~E.rej), ("XACC", E.xacc))},
    "rej_by_band": E[E.rej].groupby("band").A.agg(["size", "mean"]).round(3).to_dict("index"),
    "xacc_by_band": E[E.xacc].groupby("band").A.agg(["size", "mean"]).round(3).to_dict("index"),
    "h3_top_setups": (PF.groupby(["setup", "on"]).x.mean().unstack().assign(n_on=PF[PF.on].groupby("setup").size()).sort_values("n_on", ascending=False).head(15)
                      .round(3).rename(columns={True: "on", False: "off"}).to_dict("index"))}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps(R["descriptive"], indent=1, default=str))
log("done", {k: v["verdict"] for k, v in R["tests"].items()})
