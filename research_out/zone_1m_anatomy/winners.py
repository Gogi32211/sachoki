"""WINNERS — what do the big SPRING1M-zone winners share? (descriptive, user 2026-11-22; plan approved "ki, daiwye")

Events: liquid-500, causal zone v2 (spring_zone.zones_v2), FIRST reclaim day with the 1m signature (REC1M: undercut day first hour < 0
and close > VWAP) inside each active zone; entry = Book21 next open. Outcomes READ for 2004-01..2012-12 (MINE) ONLY — 2013-21 / 2022-26
stay closed so anything found can be sealed.
Winner = top 10 % of Book60 market-excess M among events; loser = bottom 10 %.
1. FIRST TEST: LightGBM, purged year-block CV (2004-12, 3 folds, 60-session purge) — all features vs ATR + price only; ΔAUC(top10) < 0.02 → STOP.
2. Per-feature profile inside year × ATR-q cells (label residualised on cell mean): z for winner and for loser; a feature raising both = volatility.
3. Placebo: winner label permuted within cells 500×, max |z| over all features → 99th percentile is the bar.
Features: 2,259 lake atoms (Superchart marks + Edge fires) at t and within t-9..t, dense P:/C: bins, zone/spring geometry, SPY state, beta q.
usage: nice -n 15 backend/.venv/bin/python research_out/zone_1m_anatomy/winners.py"""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, H)
import numpy as np, pandas as pd, duckdb  # noqa: E401
from multiprocessing import Pool  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
from spring_zone import zones_v2, m1_sig  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"; A = f"{LAKE}/atoms"
LO_D, HI_D = "2004-01-02", "2012-12-31"; rng = np.random.default_rng(20261122); NPERM = 500


def build_events():
    bk = Book21(first=LO_D, last="2026-10-28"); n = bk.n; c = bk.c; h = bk.h; l = bk.l; o = bk.o; D = bk.D; idx = np.arange(n)
    M = bk.market_excess(); EL = bk.ok & np.isfinite(M); sym = bk.B["sym"].to_numpy(); av = bk.B["avg_vol_20d"].to_numpy(float); vol = bk.B["volume"].to_numpy(float)
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, bk.atrp, starts, ends); Z0 = np.asarray(Z0)
    pos_in = idx - starts[sid]
    p20 = pd.Series(l).groupby(sid).transform(lambda x: x.shift(1).rolling(20, min_periods=20).min()).to_numpy()
    und = (l < p20) & (pos_in >= 21); rec_day = np.full(n, -1)
    for u in np.flatnonzero(und):
        for r in range(u, min(u + 4, ends[sid[u]])):
            if c[r] > p20[u]:
                if rec_day[r] < 0:
                    rec_day[r] = u
                break
    REC = rec_day >= 0
    con = duckdb.connect(); con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
    S = con.execute("""select cast(date as varchar)[:10] d, close from h.bars where ticker='SPY' and date <= '2021-12-31'
        qualify row_number() over (partition by date order by universe)=1 order by d""").fetchdf()
    S["e"] = S.close.ewm(span=89, adjust=False).mean(); S["below"] = S.close < S.e
    S["cross"] = (~S.below) & S.below.shift(1).fillna(False); S["rec5"] = S.cross.rolling(5, min_periods=1).max().astype(bool)
    S["state"] = np.where(S.below, "below", np.where(S.rec5, "reclaim", "above")); S["ret"] = S.close.pct_change()
    S["spy_ret20"] = S.close.pct_change(20); S["spy_dist89"] = S.close / S.e - 1
    spy = dict(zip(S.d, S.state)); spyret = dict(zip(S.d, S.ret)); s20 = dict(zip(S.d, S.spy_ret20)); s89 = dict(zip(S.d, S.spy_dist89))
    SPY = np.array([spy.get(d, "na") for d in D])
    rs = np.r_[np.nan, c[1:] / c[:-1] - 1]; rs[starts] = np.nan; rm = np.array([spyret.get(d, np.nan) for d in D])
    ok = np.isfinite(rs) & np.isfinite(rm); x = np.where(ok, rm, 0); y = np.where(ok, rs, 0)
    cs = {k: np.r_[0, np.cumsum(v)] for k, v in (("n", ok.astype(float)), ("x", x), ("y", y), ("xy", x * y), ("xx", x * x))}
    lo_i = np.maximum(idx - 59, starts[sid]); W_ = {k: v[idx + 1] - v[lo_i] for k, v in cs.items()}
    with np.errstate(all="ignore"):
        nn = W_["n"]; cov = W_["xy"] / nn - W_["x"] / nn * W_["y"] / nn; var = W_["xx"] / nn - (W_["x"] / nn) ** 2; beta = np.where(nn >= 40, cov / var, np.nan)
    R = duckdb.connect().execute(f"""select sym, d, rank() over (partition by d order by close*avg_vol_20d desc) rk
        from read_parquet('/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet')
        where close >= 8 and close*avg_vol_20d >= 3e6 and d <= '{HI_D}'""").df()
    R["d"] = R.d.astype(str); R = R[R.rk <= 500]; L5 = np.zeros(n, bool); r5 = bk.rows_of("sym", R.sym.to_numpy(), R.d.to_numpy()); L5[r5[r5 >= 0]] = True
    W = bk.in_window(idx, LO_D, HI_D)
    cand = np.flatnonzero(REC & (zid >= 0) & EL & L5 & W & (SPY != "na"))
    tasks = {}
    for u in np.unique(rec_day[cand]):
        tasks.setdefault(sym[u], []).append(D[u])
    log("1m tasks", len(tasks), "symbols", sum(len(v) for v in tasks.values()), "undercut days")
    sig = {}
    with Pool(6) as pool:
        for res in pool.imap_unordered(m1_sig, list(tasks.items()), chunksize=4):
            for s_, d_, fh, vp in res:
                sig[(s_, d_)] = (fh, vp)
    rows = []
    for r in cand:
        q = sig.get((sym[rec_day[r]], D[rec_day[r]]))
        if q and q[0] < 0 and q[1] > 0:
            rows.append((r, q[0], q[1]))
    E = pd.DataFrame(rows, columns=["j", "fh", "vwap_pos"]); E["zone"] = zid[E.j]
    E = E.sort_values("j").drop_duplicates("zone", keep="first").reset_index(drop=True)          # ONE event per zone: the first
    j = E.j.to_numpy(); u = rec_day[j]
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1); bq = np.full(n, -1)
    for yy in np.unique(yrs[EL & W]):
        g = np.flatnonzero(EL & W & (yrs == yy)); qs = np.quantile(dv[g], [.2, .4, .6, .8]); dvq[g] = np.searchsorted(qs, dv[g], side="right")
        gb = g[np.isfinite(beta[g])]; qb = np.quantile(beta[gb], [.2, .4, .6, .8]); bq[gb] = np.searchsorted(qb, beta[gb], side="right")
    atr = bk.atrp
    zi = zid[j]
    E = E.assign(sym=sym[j], d=D[j], yr=yrs[j], M=M[j], raw60=bk.R2[j], aq=np.asarray(bk.aq(j)), band=bk.band[j], dvq=dvq[j], bq=bq[j], spy=SPY[j],
                 spy_ret20=[s20.get(d, np.nan) for d in D[j]], spy_dist89=[s89.get(d, np.nan) for d in D[j]],
                 price=c[j], atrp=atr[j], beta60=beta[j],
                 zone_w_atr=(HI[j] - LO[j]) / (c[j] * atr[j] / 100), zone_w_pct=(HI[j] / LO[j] - 1) * 100, zone_age=j - Z0[zi],
                 pos_zone=(c[j] - LO[j]) / (HI[j] - LO[j]), und_depth_atr=(p20[u] - l[u]) / (c[u] * atr[u] / 100), rec_lag=j - u,
                 und_rv=vol[u] / av[u], rec_rv=vol[j] / av[j], rec_body=(c[j] - o[j]) / (h[j] - l[j] + 1e-9),
                 rec_close_pos=(c[j] - l[j]) / (h[j] - l[j] + 1e-9), und_close_pos=(c[u] - l[u]) / (h[u] - l[u] + 1e-9),
                 ret20=c[j] / c[np.maximum(j - 20, starts[sid[j]])] - 1, ret60=c[j] / c[np.maximum(j - 60, starts[sid[j]])] - 1)
    prior = np.zeros(len(E))                                                                    # earlier reclaims (any) inside the same zone
    for k, (jj, z0) in enumerate(zip(j, Z0[zi])):
        prior[k] = REC[z0:jj].sum()
    E["prior_reclaims"] = prior
    return E


def lake_rows(E):
    B = pd.read_parquet(f"{LAKE}/bars_1d.parquet", columns=["sym", "d"]); B["d"] = B.d.astype(str)
    key = pd.Series(np.arange(len(B)), index=pd.MultiIndex.from_arrays([B.sym.to_numpy(), B.d.to_numpy()]))
    key = key[~key.index.duplicated()]
    r = key.reindex(pd.MultiIndex.from_arrays([E.sym.to_numpy(), E.d.to_numpy()])).to_numpy()
    return np.where(np.isfinite(r), r, -1).astype(np.int64)


def atom_features(r):
    meta = json.load(open(f"{A}/atoms.json")); names = meta["names"]; fam = meta["family"]
    tid = np.load(f"{A}/tid.npy", mmap_mode="r"); ip = np.load(f"{A}/indptr.npy"); RW = np.load(f"{A}/rows.npy", mmap_mode="r")
    okr = r >= 0; rr = np.where(okr, r, 0); lo = rr.copy()
    for k in range(1, 10):                                                                  # window start, same chain only
        cand = rr - k; same = (cand >= 0) & (tid[np.maximum(cand, 0)] == tid[rr]); lo = np.where(same & (lo == cand + 1), cand, lo)
    F0 = np.zeros((len(r), len(names)), bool); F9 = np.zeros((len(r), len(names)), bool)
    for a in range(len(names)):
        s = np.asarray(RW[ip[a]:ip[a + 1]])
        if len(s) == 0:
            continue
        i0 = np.searchsorted(s, rr, "left"); i1 = np.searchsorted(s, rr, "right"); il = np.searchsorted(s, lo, "left")
        F0[:, a] = (i1 > i0) & okr; F9[:, a] = (i1 > il) & okr
    dn = {}
    for f in sorted(os.listdir(f"{A}/dense")):
        if f.endswith(".npy"):
            v = np.load(f"{A}/dense/{f}", mmap_mode="r"); dn[f[:-4]] = np.where(okr, np.asarray(v[rr]), -1)
    return names, fam, F0, F9, dn


def auc(y, p):
    from sklearn.metrics import roc_auc_score
    return roc_auc_score(y, p) if 0 < y.sum() < len(y) else np.nan


def main():
    E = build_events(); log("events", len(E), "zones · tickers", E.sym.nunique(), "· days", E.d.nunique())
    E = E[np.isfinite(E.M)].reset_index(drop=True)
    q90, q10 = E.M.quantile(.9), E.M.quantile(.1); E["win"] = (E.M >= q90).astype(int); E["lose"] = (E.M <= q10).astype(int)
    log(f"winner cut M ≥ {q90:.1f} pp · loser cut ≤ {q10:.1f} pp · mean {E.M.mean():.2f} median {E.M.median():.2f}")
    r = lake_rows(E); log("lake match", f"{(r >= 0).mean():.3f}")
    names, fam, F0, F9, dn = atom_features(r); log("atoms loaded", len(names))
    E.to_parquet(f"{H}/data/winners_events.parquet")
    out = {"note": "descriptive; liquid-500; SPRING1M first event per zone v2; outcomes 2004-01..2012-12 ONLY", "n_events": len(E),
           "cut_win": q90, "cut_lose": q10}
    # ---------- 0. profile of winners vs all (numeric descriptors) ----------
    num = ["price", "atrp", "beta60", "zone_w_atr", "zone_w_pct", "zone_age", "pos_zone", "und_depth_atr", "rec_lag", "und_rv", "rec_rv", "rec_body",
           "rec_close_pos", "und_close_pos", "ret20", "ret60", "fh", "vwap_pos", "spy_ret20", "spy_dist89", "prior_reclaims"]
    prof = pd.DataFrame({g: E[E[k] == 1][num].median() for g, k in (("winners", "win"), ("losers", "lose"))}); prof["all"] = E[num].median()
    out["profile_median"] = prof.round(3).to_dict()
    cat = {}
    for col in ("yr", "spy", "band", "aq", "bq"):
        g = E.groupby(col)
        cat[col] = pd.DataFrame({"n": g.size(), "P_win": g.win.mean().round(3), "P_lose": g.lose.mean().round(3), "M_mean": g.M.mean().round(2),
                                 "M_med": g.M.median().round(2)}).reset_index().astype(str).to_dict("records")
    out["categorical"] = cat
    # ---------- 1. FIRST TEST: predictability beyond ATR + price ----------
    import lightgbm as lgb
    X_base = E[["atrp", "price", "aq", "band"]].to_numpy(float)
    keep0 = F0.mean(0) >= 0.01; keep9 = F9.mean(0) >= 0.01
    X_all = np.c_[E[num + ["aq", "band", "bq"]].to_numpy(float), np.column_stack([dn[k] for k in dn]).astype(float),
                  F0[:, keep0].astype(float), F9[:, keep9].astype(float), pd.get_dummies(E.spy).to_numpy(float)]
    folds = [("2004", "2006"), ("2007", "2009"), ("2010", "2012")]; dd = pd.to_datetime(E.d)
    FT = {}
    for tgt in ("win", "lose"):
        y = E[tgt].to_numpy(); P = {"base": np.full(len(E), np.nan), "all": np.full(len(E), np.nan)}
        for a_, b_ in folds:
            te = (E.yr >= a_) & (E.yr <= b_); lo_ = pd.Timestamp(f"{a_}-01-01") - pd.Timedelta(days=90); hi_ = pd.Timestamp(f"{b_}-12-31") + pd.Timedelta(days=90)
            tr = ~((dd >= lo_) & (dd <= hi_))                                                    # purge 60 sessions ≈ 90 calendar days both sides
            for nm, X in (("base", X_base), ("all", X_all)):
                m = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.03, num_leaves=15, min_child_samples=40, subsample=0.8, subsample_freq=1,
                                       colsample_bytree=0.3, reg_lambda=5, verbose=-1, random_state=1)
                m.fit(X[tr.to_numpy()], y[tr.to_numpy()]); P[nm][te.to_numpy()] = m.predict_proba(X[te.to_numpy()])[:, 1]
        a_b, a_a = auc(y, P["base"]), auc(y, P["all"])
        fold = {f"{a_}-{b_}": {"base": round(auc(y[(E.yr >= a_) & (E.yr <= b_)], P["base"][(E.yr >= a_) & (E.yr <= b_)]), 3),
                                "all": round(auc(y[(E.yr >= a_) & (E.yr <= b_)], P["all"][(E.yr >= a_) & (E.yr <= b_)]), 3)} for a_, b_ in folds}
        # what does the top predicted decile actually earn?
        dec = pd.qcut(P["all"], 10, labels=False, duplicates="drop")
        FT[tgt] = {"auc_base": round(a_b, 3), "auc_all": round(a_a, 3), "delta": round(a_a - a_b, 3), "folds": fold,
                   "M_by_pred_decile": pd.Series(E.M.to_numpy()).groupby(dec).mean().round(2).to_dict(),
                   "Mmed_by_pred_decile": pd.Series(E.M.to_numpy()).groupby(dec).median().round(2).to_dict()}
        log("FIRST TEST", tgt, FT[tgt])
    out["first_test"] = FT; out["first_test_STOP"] = bool(FT["win"]["delta"] < 0.02)
    # ---------- 2. per-feature profile + 3. placebo ----------
    cell = (E.yr + "_" + E.aq.astype(str)).to_numpy(); cid, cinv = np.unique(cell, return_inverse=True)
    feats, Fm = [], []
    for a in range(len(names)):
        for tag, F in (("@t", F0), ("@t-9..t", F9)):
            if F[:, a].sum() >= 30 and (~F[:, a]).sum() >= 30:
                feats.append((names[a], fam[a], tag)); Fm.append(F[:, a])
    for k, v in dn.items():
        for b in range(5 if k.startswith("P:") or k == "C:atrq" else int(v.max()) + 1):
            f = v == b
            if f.sum() >= 30 and (~f).sum() >= 30:
                feats.append((f"{k}={b}", "DENSE", "@t")); Fm.append(f)
    for col, nb in (("spy", None), ("bq", None)):
        for b in np.unique(E[col]):
            f = (E[col] == b).to_numpy()
            if f.sum() >= 30 and (~f).sum() >= 30:
                feats.append((f"{col}={b}", "CTX", "@t")); Fm.append(f)
    for col in ("zone_w_atr", "zone_age", "pos_zone", "und_depth_atr", "rec_lag", "und_rv", "rec_rv", "rec_close_pos", "fh", "vwap_pos", "prior_reclaims", "beta60", "ret60"):
        qs = np.unique(np.nanquantile(E[col], [.2, .4, .6, .8])); bb = np.searchsorted(qs, E[col].to_numpy(), side="right")
        for b in np.unique(bb):
            f = bb == b
            if f.sum() >= 30 and (~f).sum() >= 30:
                feats.append((f"{col}_q{b}", "GEOM", "@t")); Fm.append(f)
    Fm = np.array(Fm, dtype=np.float32).T; nf = Fm.sum(0); log("features in pool", Fm.shape[1])

    def zstat(y):                                                                          # y residualised on cell mean → z per feature
        cm = np.bincount(cinv, y) / np.bincount(cinv); res = y - cm[cinv]; sd = res.std()
        return (Fm.T @ res) / (sd * np.sqrt(nf) * np.sqrt(1 - nf / len(y)))

    def perm_within(y):
        yp = y.copy()
        for c_ in range(len(cid)):
            ii = np.flatnonzero(cinv == c_); yp[ii] = y[rng.permutation(ii)]
        return yp
    yw = E.win.to_numpy(float); yl = E.lose.to_numpy(float)
    zw, zl = zstat(yw), zstat(yl)
    maxw = np.array([np.abs(zstat(perm_within(yw))).max() for _ in range(NPERM)]); log("placebo done")
    bar = float(np.percentile(maxw, 99)); bar95 = float(np.percentile(maxw, 95))
    Mres = E.M.to_numpy() - (np.bincount(cinv, E.M.to_numpy()) / np.bincount(cinv))[cinv]
    T = pd.DataFrame(feats, columns=["feature", "family", "when"]); T["n"] = nf.astype(int); T["z_win"] = zw.round(2); T["z_lose"] = zl.round(2)
    T["P_win"] = (Fm.T @ yw / nf).round(3); T["P_lose"] = (Fm.T @ yl / nf).round(3)
    T["M_cellres"] = (Fm.T @ Mres / nf).round(2)
    T["M_med"] = [round(float(np.median(E.M.to_numpy()[Fm[:, i] > 0])), 2) for i in range(Fm.shape[1])]
    T["type"] = np.where((T.z_win > 2) & (T.z_lose > 2), "VOLATILITY (both tails)", np.where((T.z_win > 2) & (T.z_lose < 0), "SELECTOR", np.where(
        (T.z_win < -2) & (T.z_lose > 2), "ANTI", "")))
    T["beats_placebo99"] = np.abs(T.z_win) > bar
    T = T.sort_values("z_win", ascending=False)
    out["placebo"] = {"perms": NPERM, "max_abs_z_p95": round(bar95, 2), "max_abs_z_p99": round(bar, 2), "max_abs_z_real": round(float(np.abs(zw).max()), 2),
                      "n_beating_p99": int(T.beats_placebo99.sum()), "n_beating_p95": int((np.abs(T.z_win) > bar95).sum())}
    log("PLACEBO", out["placebo"])
    out["top_winner_features"] = T.head(40).to_dict("records"); out["top_anti_features"] = T.tail(25).to_dict("records")
    out["top_loser_features"] = T.sort_values("z_lose", ascending=False).head(25).to_dict("records")
    T.to_csv(f"{H}/WINNERS_features.csv", index=False)
    W_ = E[E.win == 1].sort_values("M", ascending=False)
    W_[["sym", "d", "M", "raw60", "price", "atrp", "spy", "zone_w_pct", "zone_age", "und_depth_atr", "rec_lag", "fh", "vwap_pos"]].round(2).to_csv(
        f"{H}/WINNERS_list.csv", index=False)
    out["winners_by_year"] = W_.yr.value_counts().sort_index().to_dict(); out["events_by_year"] = E.yr.value_counts().sort_index().to_dict()
    out["winners_top_tickers"] = W_.sym.value_counts().head(15).to_dict()
    json.dump(out, open(f"{H}/WINNERS.json", "w"), indent=1, default=str, ensure_ascii=False)
    pd.set_option("display.width", 250); pd.set_option("display.max_columns", 20)
    print(prof.round(3).to_string()); print(T.head(30).to_string(index=False)); print(T.tail(12).to_string(index=False))
    log("done")


if __name__ == "__main__":
    main()
