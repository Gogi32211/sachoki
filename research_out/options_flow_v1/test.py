"""OPTIONS_FLOW_V1 — the sealed test (spec.json / SPEC.md). Needs data/features.parquet (features.py, no outcomes).
usage: backend/.venv/bin/python research_out/options_flow_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
from scipy.stats import spearmanr
import logging; logging.disable(logging.WARNING)
from book2 import Book21                                                         # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 3
bk = Book21(first="2024-11-01", last="2026-10-28")
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2; c = bk.c; SYM = bk.B["sym"].astype(str).to_numpy()
log("frame", n, "ok", int(bk.ok.sum()))


def join(col_vals, keys, dates):
    U_, inv = np.unique(np.r_[col_vals, keys], return_inverse=True); fc, qc = inv[:n], inv[n:]
    DAYS = np.unique(D); fd = np.searchsorted(DAYS, D); qd = np.searchsorted(DAYS, dates); okd = qd < len(DAYS)
    okd[okd] &= DAYS[np.minimum(qd, len(DAYS) - 1)][okd] == dates[okd]
    FK = fc.astype(np.int64) * 20000 + fd; ORD = np.argsort(FK, kind="stable"); SK = FK[ORD]
    q = qc.astype(np.int64) * 20000 + np.minimum(qd, len(DAYS) - 1); pos = np.minimum(np.searchsorted(SK, q), n - 1)
    return np.where(okd & (SK[pos] == q), ORD[pos], -1)


F = pd.read_parquet(f"{H}/data/features.parquet")
fi = join(SYM, F.u.astype(str).to_numpy(), F.d.astype(str).to_numpy()); F["i"] = fi
log("feature rows", len(F), "on frame", int((fi >= 0).sum()), "underlyings on frame", F.u[fi >= 0].nunique())
F = F[F.i >= 0].drop_duplicates("i")
# split guard: jump in log(S / frame close) > 0.3 → ±20 sessions
F = F.sort_values(["u", "d"]); F["lr"] = np.log(F.S / c[F.i.to_numpy()]); F["jump"] = F.groupby("u").lr.diff().abs() > 0.3
SPLIT = np.zeros(n, bool)
for i in F.i[F.jump].to_numpy():
    lo, hi = max(i - 20, 0), min(i + 21, n); SPLIT[lo:hi] |= tk[lo:hi] == tk[i]
log("split jumps", int(F.jump.sum()), "rows guarded", int(SPLIT.sum()), "rows |log S/close| > 0.3 (descriptive)", int((F.lr.abs() > 0.3).sum()))
# earnings coverage + windows
E = pd.read_parquet(f"{RO}/earn_stage0_v1/data/earn_timing.parquet", columns=["ticker_asof_event", "reaction_session"]).dropna()
E = E[E.reaction_session >= "2024-09-01"]
cov = set(E.ticker_asof_event) & set(F.u)
ei = join(SYM, E.ticker_asof_event.astype(str).to_numpy(), E.reaction_session.astype(str).to_numpy()); ei = ei[ei >= 0]
EARN = np.zeros(n, bool)
for i in ei:
    lo, hi = max(i - 3, 0), min(i + 2, n); EARN[lo:hi] |= tk[lo:hi] == tk[i]
COV = np.zeros(n, bool); HAS = np.zeros(n, bool); HAS[F.i.to_numpy()] = True
COV[F.i[F.u.isin(cov)].to_numpy()] = True
log("earnings-covered underlyings", len(cov), "earn rows", int(EARN.sum()))
feat = {k: np.full(n, np.nan) for k in ("pcr_z", "call_x", "skew", "iv_atm", "pcr")}
for k in feat:
    feat[k][F.i.to_numpy()] = F[k].to_numpy()
idx = np.arange(n); W = {w: bk.in_window(idx, *WIN[w]) for w in ("MINE", "VERIFY")}; MV = W["MINE"] | W["VERIFY"]
BASE_ALL = bk.ok & np.isfinite(A2) & HAS & COV & ~SPLIT & MV
U = BASE_ALL & ~EARN; UE = BASE_ALL & EARN
# SKEW top decile per day (within U ∪ UE separately computed on U rows)
sk = pd.Series(feat["skew"]); rk = np.full(n, np.nan)
m_ = (U | UE) & np.isfinite(feat["skew"])
rk[m_] = pd.DataFrame({"d": D[m_], "s": feat["skew"][m_]}).groupby("d").s.rank(pct=True).to_numpy()
ARMS = {"H1_PCR_fear": (feat["pcr_z"] >= 2, np.isfinite(feat["pcr_z"]), +1, "pcr_z"),
        "H2_CALL_SURGE": (feat["call_x"] >= 3, np.isfinite(feat["call_x"]), +1, "call_x"),
        "H3_SKEW_STEEP": (rk >= 0.9, np.isfinite(rk), -1, "skew")}
mean = lambda m: float(np.nanmean(A2[m])) if m.any() else float("nan")
VOLX = bk.B.volume.to_numpy(float) >= 2 * bk.B.avg_vol_20d.to_numpy(float)


def contrast(xa, da, xb, db_, q, nb=5000, mb=20, seed=20261124, block=True):
    days = np.unique(np.r_[da, db_]); ia, ib = np.searchsorted(days, da), np.searchsorted(days, db_)
    sa, wa = np.bincount(ia, xa, len(days)), np.bincount(ia, None, len(days)).astype(float)
    sb, wb = np.bincount(ib, xb, len(days)), np.bincount(ib, None, len(days)).astype(float)
    rng_ = np.random.default_rng(seed); N = len(days); out = np.empty(nb)
    for b in range(nb):
        if block:
            ix_ = np.empty(N, np.int64); i_ = 0
            while i_ < N:
                s_ = rng_.integers(N); L_ = rng_.geometric(1 / mb); kk = min(L_, N - i_); ix_[i_:i_ + kk] = (s_ + np.arange(kk)) % N; i_ += kk
        else:
            ix_ = rng_.integers(0, N, N)
        out[b] = sa[ix_].sum() / max(wa[ix_].sum(), 1e-9) - sb[ix_].sum() / max(wb[ix_].sum(), 1e-9)
    return float(np.percentile(out, q))


def daily_ic(f, m):
    df = pd.DataFrame({"d": D[m], "f": f[m], "a": A2[m]}); out = []
    for _, g in df.groupby("d"):
        if len(g) >= 30:
            out.append(spearmanr(g.f, g.a).correlation)
    return float(np.nanmean(out)), len(out)


res = {"spec": f"spec.json seal {SEAL}", "universe": {"underlyings_covered": len(cov), "U_bars": {w: int((U & W[w]).sum()) for w in W},
       "earn_bars": int(UE.sum()), "split_guarded": int(SPLIT.sum())}, "tests": {}, "descriptive": {}}
log("U", res["universe"])
M_ = (pd.Series(D).str[:7]).to_numpy()
for nm, (arm_, fin, side, fk) in ARMS.items():
    base_dom = U & fin; A_m = base_dom & arm_; B_m = base_dom & ~arm_
    ic, nic = daily_ic(feat[fk] if fk != "skew" else feat["skew"], base_dom & W["MINE"])
    ov = float(VOLX[A_m & W["MINE"]].mean()) if (A_m & W["MINE"]).any() else float("nan")
    stop = (side * ic < 0.01) or (nm == "H2_CALL_SURGE" and ov > 0.8)
    dl = mean(A_m) - mean(B_m); mi = mean(A_m & W["MINE"]) - mean(B_m & W["MINE"]); ve = mean(A_m & W["VERIFY"]) - mean(B_m & W["VERIFY"])
    q = 100 * ALPHA if side > 0 else 100 * (1 - ALPHA)
    bb = contrast(A2[A_m], D[A_m], A2[B_m], D[B_m], q); db = contrast(A2[A_m], D[A_m], A2[B_m], D[B_m], q, block=False)
    mm = (pd.Series(A2[A_m]).groupby(M_[A_m]).mean() - pd.Series(A2[B_m]).groupby(M_[B_m]).mean()).dropna()
    nd = len(np.unique(D[A_m])); nt = len(np.unique(tk[A_m])); mshare = float((side * mm > 0).mean())
    ok = (not stop) and side * dl >= 0.5 and side * bb > 0 and side * mi > 0 and side * ve > 0 and nd >= 100 and nt >= 50 and mshare >= 0.6
    r = {"MINE_IC": round(ic, 4), "IC_days": nic, "H2_stockvol_overlap": round(ov, 3) if nm == "H2_CALL_SURGE" else None, "STOP": bool(stop),
         "n_arm": int(A_m.sum()), "n_base": int(B_m.sum()), "delta": round(dl, 3), "arm_A2": round(mean(A_m), 3), "base_A2": round(mean(B_m), 3),
         "MINE": round(mi, 3), "VERIFY": round(ve, 3), "block_bound": round(bb, 3), "day_bound": round(db, 3), "months_claimed": f"{int((side * mm > 0).sum())}/{len(mm)}",
         "days": nd, "tickers": nt, "median_arm": round(float(np.nanmedian(A2[A_m])), 3),
         "earnings_window_delta": round(mean(UE & fin & arm_) - mean(UE & fin & ~arm_), 3), "earnings_n": int((UE & fin & arm_).sum()),
         "verdict": "FORWARD_CANDIDATE" if ok else ("WEAK" if (not stop and side * dl >= 0.3 and side * db > 0) else "NULL")}
    res["tests"][nm] = r
    log(nm, r["verdict"], "IC", r["MINE_IC"], "Δ", r["delta"], "M/V", r["MINE"], r["VERIFY"], "bound", r["block_bound"], "n", r["n_arm"], "months", r["months_claimed"])
DS = res["descriptive"]
base_dom = U & np.isfinite(feat["call_x"]); sv = base_dom & VOLX
DS["H2_inside_stockvol_days"] = {"n_surge": int((sv & (feat["call_x"] >= 3)).sum()), "surge_minus_nosurge": round(mean(sv & (feat["call_x"] >= 3)) - mean(sv & (feat["call_x"] < 3)), 3)}
DS["H2_outside_stockvol_days"] = {"n_surge": int((base_dom & ~VOLX & (feat["call_x"] >= 3)).sum()),
                                   "surge_minus_nosurge": round(mean(base_dom & ~VOLX & (feat["call_x"] >= 3)) - mean(base_dom & ~VOLX & (feat["call_x"] < 3)), 3)}
m = U & np.isfinite(feat["pcr_z"]); DS["PCR_z_le_-2"] = {"n": int((m & (feat["pcr_z"] <= -2)).sum()), "minus_rest": round(mean(m & (feat["pcr_z"] <= -2)) - mean(m & (feat["pcr_z"] > -2)), 3)}
m = U & np.isfinite(feat["iv_atm"]); ivr = np.full(n, np.nan)
ivr[m] = pd.DataFrame({"d": D[m], "s": feat["iv_atm"][m]}).groupby("d").s.rank(pct=True).to_numpy()
DS["IV_ATM_decile_ladder_minus_U"] = {int(k): round(float(v), 3) for k, v in (pd.Series(A2[m]).groupby(np.minimum((ivr[m] * 10).astype(int), 9)).mean() - mean(m)).items()}
m = U & np.isfinite(rk); DS["SKEW_decile_ladder_minus_U"] = {int(k): round(float(v), 3) for k, v in (pd.Series(A2[m]).groupby(np.minimum((rk[m] * 10).astype(int), 9)).mean() - mean(m)).items()}
for nm, (arm_, fin, side, fk) in ARMS.items():
    DS[f"{nm}_price_bands"] = {bl: [int((U & fin & arm_ & (bk.band == b)).sum()), round(mean(U & fin & arm_ & (bk.band == b)) - mean(U & fin & ~arm_ & (bk.band == b)), 3)]
                               for b, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89"))}
log("descriptive", json.dumps(DS)[:1500])
res["verdict_summary"] = {k: v["verdict"] for k, v in res["tests"].items()}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json", res["verdict_summary"])
