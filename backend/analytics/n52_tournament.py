"""N5.2 — the forecaster tournament (docs/analytics_brain_architecture.html, L5). "Algorithms change and are selected" = weight
moves to whichever method has actually forecast better, PROSPECTIVELY.

Target: for every (month-end snapshot S, signal) the realised day-mean Book60 A of the signal's fire days in (S, S + 6 months]
(y = beliefs.next6). It is known only when settled: matured_at = S + 126 + 61 trading days.

Walk-forward: at each snapshot S a forecaster may learn ONLY from pairs with matured_at ≤ S (prequential; acceptance test).
Each forecaster gives a Gaussian predictive N(μ, σ²); σ² = pv · κ_F with κ_F = the forecaster's own past mean of resid² / pv
(expanding, so each method learns its own honesty). Scores: log-score, Brier of P(y > 0) = Φ(μ/σ), squared error.

  F1 static      μ = the signal's long-run settled level (all its fire days ≤ S − 61)
  F2 kalman      μ = the N5.1 belief m (production since phase 3)
  F3 regime      μ = m + γ[SPY state at S]; γ = past mean residual (y − m) per state (4 SPY trend × vol states)
  F4 factor      μ = m + ridge on [common factor state at S (trailing 60 settled days of RS / mom / rev / dd / size returns),
                     signal exposure × factor state (RS share, mean ret60 / ret5 / dd60 bin of its events ≤ S)]
  F5 context     μ = LightGBM(m, v, q, longrun, class, days, exposures, factor state, SPY state) on past pairs, refit each January
  F6 ensemble    weights w_F ∝ exp(Σ ρ^(S−τ) · mean log-score_F,τ) over settled snapshots τ, ρ = 0.97 per month; μ = Σ w μ_F,
                 σ² = Σ w (σ_F² + μ_F²) − μ²
Probability: P(y > 0) = Φ(a + b·μ/σ) with (a, b) a probit fitted at each S on the forecaster's own SETTLED pairs (prequential
recalibration; b < 1 = the raw σ was too confident). Phase 3 missed ECE ≤ 0.03 because time shocks move every signal together.
Leaderboard per period (2010-16 / 2017-26) + Diebold-Mariano vs F2 with Newey-West (lag 6, overlapping horizons) on the
per-snapshot mean loss difference. CHAMPION = the forecaster with the best 2017-26 log-score whose DM p < 0.05 vs F2, else F2.
Outputs: lake/tournament.parquet (S, signal, F, μ, σ, y), lake/leaderboard.json; the latest snapshot's champion probability is
read by beliefs.table (p_champ)."""
import os, sys, json, time, warnings
import numpy as np, pandas as pd
from scipy.stats import norm
from scipy.optimize import minimize
warnings.filterwarnings("ignore", message="X does not have valid feature names")
from . import paths

A = os.path.join(paths.LAKE, "atoms"); DN = os.path.join(A, "dense")
F = ("F1_static", "F2_kalman", "F3_regime", "F4_factor", "F5_context", "F6_ensemble")
H6, SETTLE = 126, 61
FACT = ("rs", "mom", "rev", "dd", "size")


def _exposures(st, signals, snaps_idx, log):
    """per (signal, snapshot) mean exposure of its events with fire day ≤ S: RS share, mean ret60 / ret5 / dd60 bin."""
    elig = np.asarray(st.elig)
    dens = {k: np.load(os.path.join(DN, f), mmap_mode="r") for k, f in (("rs", "C:rs.npy"), ("m60", "P:ret60.npy"), ("r5", "P:ret5.npy"), ("dd", "P:dd60.npy"))}
    out = {}
    for nm in signals:
        r = st.atom_rows(nm); r = r[elig[r]]
        d = np.asarray(st.day[r]); o = np.argsort(d, kind="stable"); r, d = r[o], d[o]
        cols = {}
        for k, arr in dens.items():
            x = np.asarray(arr[r]).astype(float); x[x < 0] = np.nan
            if k != "rs":
                x = x - 2
            ok = np.isfinite(x); cs = np.cumsum(np.where(ok, x, 0)); cn = np.cumsum(ok)
            k_ = np.searchsorted(d, snaps_idx, side="right") - 1
            cols[k] = np.where(k_ >= 0, cs[np.clip(k_, 0, None)] / np.maximum(cn[np.clip(k_, 0, None)], 1), np.nan)
        out[nm] = cols
    log("N5.2 exposures", len(out))
    return out


def _factor_state(st, snaps_idx):
    Fd = pd.read_parquet(os.path.join(paths.LAKE, "factors.parquet")); Fd = Fd[Fd.kind == "book60"].sort_values("day")
    days = Fd.day.to_numpy(); M = Fd[list(FACT)].to_numpy()
    res = np.full((len(snaps_idx), len(FACT)), np.nan)
    for i, S in enumerate(snaps_idx):
        hi = np.searchsorted(days, S - SETTLE, side="right"); lo = max(0, hi - 60)
        if hi > lo:
            res[i] = M[lo:hi].mean(0)
    return res


def _ece(p, o):
    m = np.isfinite(p); p, o = p[m], o[m]; e = np.clip((p * 10).astype(int), 0, 9)
    return float(sum((e == b).mean() * abs(p[e == b].mean() - o[e == b].mean()) for b in range(10) if (e == b).any()))


def _nw_t(x, lag=6):
    x = np.asarray(x, float); x = x[np.isfinite(x)]; n = len(x)
    if n < 20:
        return np.nan, np.nan
    u = x - x.mean(); g0 = (u * u).mean(); s = g0
    for k in range(1, lag + 1):
        s += 2 * (1 - k / (lag + 1)) * (u[k:] * u[:-k]).mean()
    t = x.mean() / np.sqrt(s / n); return float(t), float(2 * norm.sf(abs(t)))


def build(log=print):
    t0 = time.time()
    from .engine import Store
    import lightgbm as lgb
    st = Store.get()
    B = pd.read_parquet(os.path.join(paths.LAKE, "beliefs.parquet"))
    snaps = np.sort(B.as_of.unique()); sidx = np.searchsorted(st.days, snaps, side="right") - 1
    s_of = dict(zip(snaps, sidx))
    B["S"] = B.as_of.map(s_of).astype(int); B["matured_at"] = B.S + H6 + SETTLE
    sigs = sorted(B.signal.unique())
    EX = _exposures(st, sigs, sidx, log); FS = _factor_state(st, sidx)
    spy = np.asarray(st.dense_arr("C:spy"))
    # SPY state per snapshot day (any row of that day carries it)
    ud, first = np.unique(np.asarray(st.day), return_index=True); first_row = dict(zip(ud.tolist(), first.tolist()))
    B["spy"] = B.S.map(lambda s: int(spy[first_row.get(int(s), 0)]))
    si = {s: i for i, s in enumerate(snaps)}
    for k in ("rs", "m60", "r5", "dd"):
        B[f"x_{k}"] = [EX[nm][k][si[a]] for nm, a in zip(B.signal, B.as_of)]
    for j, f in enumerate(FACT):
        B[f"f_{f}"] = B.as_of.map(lambda a, j=j: FS[si[a], j])
    B["cls_v"] = (B.cls == "variable").astype(int)
    B = B.sort_values(["S", "signal"]).reset_index(drop=True)
    feats5 = ["m", "v", "q", "longrun", "cls_v", "days", "x_rs", "x_m60", "x_r5", "x_dd", *[f"f_{f}" for f in FACT], "spy"]
    pv = np.maximum(B.pv.to_numpy(), 1e-6)
    MU = {f: np.full(len(B), np.nan) for f in F}; SD = {f: np.full(len(B), np.nan) for f in F}
    y = B.next6.to_numpy(); S_arr = B.S.to_numpy(); mat = B.matured_at.to_numpy()
    kappa_hist = {f: [] for f in F}
    model5 = None; last_fit_year = None
    w_hist = []
    groups = B.groupby("S").indices
    for S in sorted(groups):
        idx = groups[S]; past = np.flatnonzero((mat <= S) & np.isfinite(y))
        cur = B.iloc[idx]
        MU["F1_static"][idx] = cur.longrun.to_numpy(); MU["F2_kalman"][idx] = cur.m.to_numpy()
        if len(past) > 500:
            res = y[past] - B.m.to_numpy()[past]
            g = pd.Series(res).groupby(B.spy.to_numpy()[past]).mean()
            MU["F3_regime"][idx] = cur.m.to_numpy() + cur.spy.map(g).fillna(0).to_numpy()
            def design(D):
                f = D[[f"f_{k}" for k in FACT]].to_numpy(); x = D[["x_rs", "x_m60", "x_r5", "x_dd"]].fillna(0).to_numpy()
                inter = np.column_stack([x[:, 0] * f[:, 0], x[:, 1] * f[:, 1], x[:, 2] * f[:, 2], x[:, 3] * f[:, 3]])
                return np.nan_to_num(np.column_stack([f, inter, np.ones(len(D))]))
            Xp = design(B.iloc[past]); lam = 10.0
            beta = np.linalg.solve(Xp.T @ Xp + lam * np.eye(Xp.shape[1]), Xp.T @ res)
            MU["F4_factor"][idx] = cur.m.to_numpy() + design(cur) @ beta
            yr = str(st.days[S])[:4]
            if model5 is None or (yr != last_fit_year and str(st.days[S])[5:7] == "01") or last_fit_year is None:
                if len(past) > 2000:
                    model5 = lgb.LGBMRegressor(n_estimators=200, learning_rate=0.03, num_leaves=15, min_child_samples=200,
                                               subsample=0.8, subsample_freq=1, colsample_bytree=0.8, verbose=-1, random_state=7)
                    model5.fit(B.iloc[past][feats5].to_numpy(float), res); last_fit_year = yr
            if model5 is not None:
                MU["F5_context"][idx] = cur.m.to_numpy() + model5.predict(cur[feats5].to_numpy(float))
        # σ: per forecaster learned scale κ from its own settled past
        for f in F[:-1]:
            if np.isnan(MU[f][idx]).all():
                continue
            ok = past[np.isfinite(MU[f][past])]
            kap = np.mean((y[ok] - MU[f][ok]) ** 2 / pv[ok]) if len(ok) > 200 else 4.0
            SD[f][idx] = np.sqrt(pv[idx] * kap)
        # ensemble weights from settled per-snapshot log-scores (ρ discount)
        # compare forecasters on the SAME settled snapshots (a sum over more snapshots would punish the older methods)
        pers = {}
        for f in F[:-1]:
            ok = past[np.isfinite(MU[f][past]) & np.isfinite(SD[f][past])]
            if len(ok) > 200:
                pers[f] = pd.Series(norm.logpdf(y[ok], MU[f][ok], SD[f][ok])).groupby(S_arr[ok]).mean()
        lsc = {}
        if pers:
            P_ = pd.DataFrame(pers).dropna(axis=1, thresh=12).dropna()
            if len(P_):
                age = (S - P_.index.to_numpy()) / 21.0; wt = 0.97 ** age
                lsc = {f: float((P_[f].to_numpy() * wt).sum()) for f in P_.columns}
        if lsc:
            mx = max(lsc.values()); w = {f: np.exp(v - mx) for f, v in lsc.items()}; z = sum(w.values()); w = {f: v / z for f, v in w.items()}
        else:
            w = {"F2_kalman": 1.0}
        w_hist.append({"as_of": str(st.days[S]), **{f: round(w.get(f, 0.0), 4) for f in F[:-1]}})
        mu = sum(w[f] * np.nan_to_num(MU[f][idx], nan=MU["F2_kalman"][idx]) for f in w)
        ex2 = sum(w[f] * (np.nan_to_num(SD[f][idx], nan=np.sqrt(pv[idx] * 4)) ** 2 + np.nan_to_num(MU[f][idx], nan=MU["F2_kalman"][idx]) ** 2) for f in w)
        MU["F6_ensemble"][idx] = mu; SD["F6_ensemble"][idx] = np.sqrt(np.maximum(ex2 - mu ** 2, 1e-6))
    log("N5.2 walk-forward done", f"[{time.time()-t0:.0f}s]")
    # prequential probit recalibration of every forecaster's P(y > 0)
    PC = {f: np.full(len(B), np.nan) for f in F}; o = (y > 0).astype(float)
    for f in F:
        z = MU[f] / SD[f]; ab = (0.0, 1.0)
        for S in sorted(groups):
            idx = groups[S]; tr = (mat <= S) & np.isfinite(y) & np.isfinite(z)
            if tr.sum() >= 2000:
                zt, ot = z[tr], o[tr]
                def nll(p):
                    q = np.clip(norm.cdf(p[0] + p[1] * zt), 1e-6, 1 - 1e-6); return -(ot * np.log(q) + (1 - ot) * np.log(1 - q)).mean()
                ab = tuple(minimize(nll, ab, method="Nelder-Mead").x)
                PC[f][idx] = norm.cdf(ab[0] + ab[1] * z[idx])
    log("N5.2 recalibration done", f"[{time.time()-t0:.0f}s]")
    # long table + leaderboard
    T = []
    for f in F:
        T.append(pd.DataFrame({"as_of": B.as_of, "signal": B.signal, "F": f, "mu": MU[f], "sd": SD[f], "p": PC[f], "y": y}))
    T = pd.concat(T, ignore_index=True); T.to_parquet(os.path.join(paths.LAKE, "tournament.parquet"), index=False)
    board = {"periods": {}, "weights": w_hist[-1] if w_hist else {}, "weights_history": w_hist[::3]}
    common = np.isfinite(y).copy()
    for f in F:
        common &= np.isfinite(MU[f]) & np.isfinite(SD[f]) & np.isfinite(PC[f])
    Tc = T[np.tile(common, len(F))]                                                       # every forecaster on the same pairs
    for pname, lo, hi in (("2010-16", "2010-01-01", "2016-12-31"), ("2017-26", "2017-01-01", "2099-12-31")):
        rows = {}
        base = None
        for f in F:
            d = Tc[(Tc.F == f) & (Tc.as_of >= lo) & (Tc.as_of <= hi)]
            if not len(d):
                continue
            ls = norm.logpdf(d.y, d.mu, d.sd); p = norm.cdf(d.mu / d.sd); o = (d.y > 0).astype(float)
            br = (p - o) ** 2; se = (d.y - d.mu) ** 2
            ece = _ece(np.asarray(p, float), np.asarray(o, float)); pc = d.p.to_numpy(); ece_cal = _ece(pc, np.asarray(o, float)); br_cal = float(((pc - np.asarray(o, float)) ** 2).mean())
            per = pd.DataFrame({"as_of": d.as_of, "ls": ls}).groupby("as_of").ls.mean()
            rows[f] = {"pairs": int(len(d)), "logscore": round(float(ls.mean()), 4), "brier": round(float(br.mean()), 4),
                       "mse": round(float(se.mean()), 3), "ece": round(ece, 4),
                       "ece_cal": round(ece_cal, 4), "brier_cal": round(br_cal, 4), "_per": per}
        if "F2_kalman" in rows:
            base = rows["F2_kalman"]["_per"]
            for f, r in rows.items():
                if f == "F2_kalman":
                    r["dm_t"], r["dm_p"] = None, None
                else:
                    diff = (r["_per"] - base).dropna(); t, p = _nw_t(diff.to_numpy()); r["dm_t"], r["dm_p"] = (round(t, 2), round(p, 4)) if np.isfinite(t) else (None, None)
        for r in rows.values():
            r.pop("_per", None)
        board["periods"][pname] = rows
    # per-year mean log-score gain vs F2 (feedback-read-by-year) on the common pairs
    yrs = {}
    base = Tc[Tc.F == "F2_kalman"].set_index(["as_of", "signal"])
    for f in F:
        d = Tc[Tc.F == f].set_index(["as_of", "signal"])
        g = pd.Series(norm.logpdf(d.y, d.mu, d.sd) - norm.logpdf(base.y, base.mu, base.sd), index=d.index)
        yrs[f] = g.groupby(g.index.get_level_values(0).str[:4]).mean().round(3).to_dict()
    board["years_vs_kalman"] = yrs
    test = board["periods"].get("2017-26", {})
    cands = [f for f, r in test.items() if f != "F2_kalman" and r.get("dm_p") is not None and r["dm_p"] < 0.05 and r["dm_t"] > 0]
    champ = max(cands, key=lambda f: test[f]["logscore"]) if cands else "F2_kalman"
    board["champion"] = champ; board["built"] = time.strftime("%FT%T")
    board["champion_note"] = ("Kalman stays: no forecaster beat it at p < 0.05" if champ == "F2_kalman" else
                              f"DM p {test[champ]['dm_p']}; {'holds' if test[champ]['dm_p'] < 0.05 / (len(F) - 1) else 'does NOT hold'} after the "
                              f"{len(F) - 1}-way Bonferroni (α {0.05 / (len(F) - 1):.3f})")
    json.dump(board, open(os.path.join(paths.LAKE, "leaderboard.json"), "w"), indent=1, ensure_ascii=False)
    log("N5.2 leaderboard", {p: {f: (r["logscore"], r["ece"], r["ece_cal"], r.get("dm_p")) for f, r in rows.items()} for p, rows in board["periods"].items()}, "champion", champ)


if __name__ == "__main__":
    build(); sys.exit(0)
