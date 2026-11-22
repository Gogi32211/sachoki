"""ZONE_MTF — DESCRIPTIVE, MINE 2004-12, liquid-500 (user plan approved 2026-11-22). Zone-v2 exits on the daily chart; intraday (RTH 1H x7 / 4H x2
built from Massive 1m store A, rescaled per day to the daily close basis) on the EXIT day b and on the RETURN day r (failed exits, close back inside ≤5 bars).
Questions: (A) do 1H/4H features on b separate exits that fail vs hold; (B) on r, retest (same side again ≤20 bars) vs real reversal (opposite side)?
First test: AUC(daily + intraday) − AUC(daily) < 0.02 → stop (year-grouped CV). VERIFY / HOLDOUT never computed."""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/zone_1m_anatomy")
import numpy as np, pandas as pd  # noqa: E401
from multiprocessing import Pool  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound  # noqa: E402
from spring_zone import zones_v2  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
MINE = ("2004-01-02", "2012-12-31"); ROOT = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m"
HB = [0, 60, 120, 180, 240, 300, 360, 390]; FB = [0, 240, 390]


def bars(g, edges):
    out = []
    for a, b in zip(edges[:-1], edges[1:]):
        q = g[(g.s >= a) & (g.s < b)]
        if len(q):
            out.append((q.o.iloc[0], q.h.max(), q.l.min(), q.c.iloc[-1], q.v.sum()))
        else:
            out.append((np.nan,) * 5)
    return np.array(out)


def m1(args):
    sym, items = args; out = {}
    try:
        yrs = sorted({int(d[:4]) for d, *_ in items}); parts = []
        for y in yrs:
            f = f"{ROOT}/{'A' if y <= 2021 else 'B'}/{sym}/{y}.parquet"
            if os.path.exists(f):
                parts.append(pd.read_parquet(f, columns=["t", "o", "h", "l", "c", "v", "vw"]))
        if not parts:
            return out
        df = pd.concat(parts); ts = pd.to_datetime(df.t, unit="ms", utc=True).dt.tz_convert("America/New_York")
        s = (ts.dt.hour * 60 + ts.dt.minute).to_numpy() - 570; k = (s >= 0) & (s < 390); df = df[k].copy(); df["s"] = s[k]; df["d"] = ts[k].dt.strftime("%Y-%m-%d").to_numpy()
        G = {d: g.sort_values("s") for d, g in df.groupby("d")}
        for d, dclose, edge, sgn, atr_abs in items:
            g = G.get(d)
            if g is None or len(g) < 100:
                continue
            f = dclose / g.c.iloc[-1]
            g = g.assign(o=g.o * f, h=g.h * f, l=g.l * f, c=g.c * f, vw=g.vw.fillna(g.c) * f)
            hb = bars(g, HB); fb = bars(g, FB); vw = (g.vw * g.v).sum() / max(g.v.sum(), 1)
            hc = hb[:, 3]; ok = np.isfinite(hc)
            beyond = sgn * (hc - edge) > 0
            ext_i = int(np.nanargmax(hb[:, 1])) if sgn > 0 else int(np.nanargmin(hb[:, 2]))
            ext = np.nanmax(hb[:, 1]) if sgn > 0 else np.nanmin(hb[:, 2])
            first = np.flatnonzero(beyond & ok)
            out[(sym, d)] = {"beyond1h": float(beyond[ok].mean()) if ok.any() else np.nan, "beyond4h": int((sgn * (fb[:, 3] - edge) > 0).sum()),
                             "first_beyond_h": int(first[0]) if len(first) else 7, "last1h_dir": float(sgn * (hb[6, 3] / hb[6, 0] - 1) * 100) if np.isfinite(hb[6, 0]) else np.nan,
                             "vwap_pos": float(sgn * (dclose / vw - 1) * 100), "lasth_vol": float(hb[6, 4] / max(np.nansum(hb[:, 4]), 1)),
                             "first_h_vol": float(hb[0, 4] / max(np.nansum(hb[:, 4]), 1)), "ext_hour": ext_i, "tail_atr": float(sgn * (ext - dclose) / atr_abs),
                             "pm_dir": float(sgn * (fb[1, 3] / fb[1, 0] - 1) * 100) if np.isfinite(fb[1, 0]) else np.nan}
    except Exception as e:  # noqa: BLE001
        print("ERR", sym, repr(e)[:150], flush=True)
    return out


def auc_cv(X, y, groups):
    import lightgbm as lgb
    from sklearn.metrics import roc_auc_score
    p = np.full(len(y), np.nan)
    for gk in np.unique(groups):
        te = groups == gk; tr = ~te
        m = lgb.LGBMClassifier(n_estimators=200, learning_rate=0.03, num_leaves=15, min_child_samples=80, subsample=0.8, subsample_freq=1, colsample_bytree=0.8, verbose=-1, random_state=20261124)
        m.fit(X[tr], y[tr]); p[te] = m.predict_proba(X[te])[:, 1]
    return float(roc_auc_score(y, p))


def main():
    bk = Book21(first="2003-09-10", last="2026-10-28"); n = bk.n; c = bk.c; h = bk.h; l = bk.l; o = bk.o; D = bk.D; idx = np.arange(n)
    M = bk.market_excess(); EL = bk.ok & np.isfinite(M); av = bk.B["avg_vol_20d"].to_numpy(float); v = np.nan_to_num(bk.B["volume"].to_numpy(float)); sym = bk.B["sym"].to_numpy()
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos = idx - starts[sid]; eos = bk.ends_of; atr = bk.atrp
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, atr, starts, ends); Z0, ZB, ZL, ZLO, ZHI = map(np.asarray, (Z0, ZB, ZL, ZLO, ZHI))
    ZT = pd.read_parquet(f"{RO}/zone_accum_v1/data/zones_type.parquet"); assert (ZT.z0_d.to_numpy() == D[Z0]).all()
    e200 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
    pc = np.r_[np.nan, c[:-1]]; pc[starts] = np.nan; red = c < pc; csv = np.r_[0, np.cumsum(v)]; csr = np.r_[0, np.cumsum(v * red)]
    s0 = Z0 - 19; dvs = (csr[Z0 + 1] - csr[s0]) / np.where(csv[Z0 + 1] - csv[s0] > 0, csv[Z0 + 1] - csv[s0], np.nan)
    ctx = np.where(pos[Z0] < 250, "NA", np.where((c[Z0] < e200[Z0]) & (ZT.offhi.to_numpy() >= 0.25), "DOWN", np.where((c[Z0] > e200[Z0]) & (ZT.r120.to_numpy() >= 0.20), "UP", "NEUTRAL")))
    side = pd.Series(dvs).groupby(pd.Series(D[Z0]).str[:4]).transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=["DEMAND", "MIXED", "SUPPLY"])).astype(str).to_numpy()
    TT = {("DOWN", "DEMAND"): "ACC", ("DOWN", "SUPPLY"): "REDIST", ("UP", "DEMAND"): "REACC", ("UP", "SUPPLY"): "DIST"}
    ztype = np.array([TT.get((a, b), "OTHER") for a, b in zip(ctx, side)], object)
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[EL]):
        g_ = np.flatnonzero(EL & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    rk = pd.Series(dv).where(EL).groupby(D).rank(ascending=False).to_numpy(); L500 = rk <= 500
    aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band); WM = bk.in_window(idx, *MINE) & EL
    avp = np.r_[np.nan, av[:-1]]; avp[starts] = np.nan; cpos = (c - l) / np.where(h > l, h - l, np.nan); mg = 0.5 * atr * c
    ex = np.flatnonzero((ZL != 0) & (ZB >= 0)); ex = ex[WM[ZB[ex]] & L500[ZB[ex]]]
    E = []
    for k in ex:
        b = ZB[k]; e = eos[b]; up = ZL[k] == 1; sg = 1 if up else -1; r_ = -1
        for L in range(1, 6):
            if b + L >= e:
                break
            if (c[b + L] <= ZHI[k]) if up else (c[b + L] >= ZLO[k]):
                r_ = b + L; break
        nxt = None
        if r_ >= 0:
            nxt = 0
            for q in range(r_ + 1, min(r_ + 21, e)):
                if c[q] > ZHI[k] + mg[q]:
                    nxt = 1 if up else 2; break
                if c[q] < ZLO[k] - mg[q]:
                    nxt = 2 if up else 1; break
        edge = ZHI[k] if up else ZLO[k]; wid = ZHI[k] - ZLO[k]
        E.append({"k": k, "b": b, "sg": sg, "edge": edge, "r": r_, "lag": (r_ - b) if r_ >= 0 else -1, "fail": int(r_ >= 0), "nxt": nxt,  # 1 same again, 2 opposite, 0 none
                  "d_cpos": sg * (cpos[b] - 0.5), "d_volx": v[b] / avp[b] if avp[b] > 0 else np.nan, "d_gap": sg * (o[b] / pc[b] - 1) / atr[b], "d_atrp": atr[b],
                  "d_ext": sg * (c[b] - edge) / (atr[b] * c[b]), "d_wid": wid / (atr[b] * c[b]), "type": ztype[k],
                  "r_cpos": sg * (cpos[r_] - 0.5) if r_ >= 0 else np.nan, "r_volx": (v[r_] / avp[r_]) if r_ >= 0 and avp[r_] > 0 else np.nan,
                  "r_vol_vs_b": v[r_] / max(v[b], 1) if r_ >= 0 else np.nan, "r_depth": (sg * (edge - c[r_]) / wid) if r_ >= 0 else np.nan,
                  "r_maxexc": (sg * ((h[b:r_].max() if up else l[b:r_].min()) - edge) / (atr[b] * c[b])) if r_ >= 0 else np.nan})
    E = pd.DataFrame(E); log("exits liquid-500 MINE", len(E), "fail", int(E.fail.sum()), "nxt", E.nxt.value_counts().to_dict())
    tasks = {}
    for _, row in E.iterrows():
        b = int(row.b); tasks.setdefault(sym[b], []).append((D[b], c[b], row.edge, int(row.sg), atr[b] * c[b]))
        if row.r >= 0:
            r = int(row.r); tasks[sym[b]].append((D[r], c[r], row.edge, -int(row.sg), atr[r] * c[r]))   # return day: "beyond" = back inside (opposite sign)
    log("1m tasks", len(tasks), "days", sum(len(x) for x in tasks.values()))
    F = {}
    with Pool(6) as pool:
        for res in pool.imap_unordered(m1, list(tasks.items()), chunksize=4):
            F.update(res)
    log("intraday days", len(F))
    IF = ["beyond1h", "beyond4h", "first_beyond_h", "last1h_dir", "vwap_pos", "lasth_vol", "first_h_vol", "ext_hour", "tail_atr", "pm_dir"]
    for pre, col in (("b_", "b"), ("ri_", "r")):
        vals = [F.get((sym[int(x)], D[int(x)]), {}) if x >= 0 else {} for x in E[col]]
        for f in IF:
            E[pre + f] = [q.get(f, np.nan) for q in vals]
    E["yr"] = yrs[E.b.to_numpy()]; E["Mb"] = M[E.b.to_numpy()]; E["cellb"] = pd.Series(yrs[E.b]).str.cat([pd.Series(band[E.b]).astype(str), pd.Series(aq[E.b]).astype(str), pd.Series(dvq[E.b]).astype(str)], sep="_").to_numpy()
    E["sgM_b"] = E.Mb
    R = {"n_exits": int(len(E)), "n_fail": int(E.fail.sum()), "intraday_cov_b": r3(E.b_beyond1h.notna().mean()), "intraday_cov_r": r3(E[E.fail == 1].ri_beyond1h.notna().mean())}
    DF = ["d_cpos", "d_volx", "d_gap", "d_atrp", "d_ext", "d_wid", "sg"]; tdum = pd.get_dummies(E.type, prefix="t").astype(float)
    # ---- A: fail vs hold at b
    A = E[E.b_beyond1h.notna()].copy(); TA = tdum.loc[A.index]
    XA0 = np.c_[A[DF].to_numpy(float), TA.to_numpy()]; XA1 = np.c_[XA0, A[["b_" + f for f in IF]].to_numpy(float)]
    R["A_fail_vs_hold"] = {"n": int(len(A)), "fail_rate": r3(A.fail.mean() * 100), "AUC_daily": r3(auc_cv(XA0, A.fail.to_numpy(), A.yr.to_numpy())),
                           "AUC_daily+intraday": r3(auc_cv(XA1, A.fail.to_numpy(), A.yr.to_numpy()))}
    R["A_fail_vs_hold"]["gain"] = r3(R["A_fail_vs_hold"]["AUC_daily+intraday"] - R["A_fail_vs_hold"]["AUC_daily"]); log("A", R["A_fail_vs_hold"])
    # ---- B: opposite vs same-again at r
    B = E[(E.fail == 1) & E.nxt.isin([1, 2]) & E.ri_beyond1h.notna()].copy(); TB = tdum.loc[B.index]; yB = (B.nxt == 2).astype(int).to_numpy()
    RF = ["r_cpos", "r_volx", "r_vol_vs_b", "r_depth", "r_maxexc", "lag"]
    XB0 = np.c_[B[DF + RF].to_numpy(float), TB.to_numpy()]; XB1 = np.c_[XB0, B[["ri_" + f for f in IF] + ["b_" + f for f in IF]].to_numpy(float)]
    R["B_opp_vs_same"] = {"n": int(len(B)), "opp_rate": r3(yB.mean() * 100), "AUC_daily": r3(auc_cv(XB0, yB, B.yr.to_numpy())), "AUC_daily+intraday": r3(auc_cv(XB1, yB, B.yr.to_numpy()))}
    R["B_opp_vs_same"]["gain"] = r3(R["B_opp_vs_same"]["AUC_daily+intraday"] - R["B_opp_vs_same"]["AUC_daily"]); log("B", R["B_opp_vs_same"])
    # ---- money: quintiles of each intraday feature, signed so + = in the direction of the exit
    def qtab(G, col, Mcol, cellcol, dirn):
        x = dirn * (G[Mcol] - G.groupby(cellcol)[Mcol].transform("mean"))
        out = {}
        try:
            q = pd.qcut(G[col].rank(method="first"), 5, labels=False)
        except ValueError:
            return out
        for qq, gg in G.assign(x=x, q=q).groupby("q"):
            out[int(qq)] = {"n": int(len(gg)), "x": r3(gg.x.mean()), "x_med": r3(gg.x.median()), "lo": r3(gg[col].min()), "hi": r3(gg[col].max()),
                            "P_fail": r3(gg.fail.mean() * 100) if "fail" in gg else None}
        return out
    A["xdir"] = 1
    E.to_parquet(f"{H}/data/events_mine.parquet", index=False)
    import lightgbm as lgb
    for nm, X0, y0, cols in (("A_daily_importance", XA0, A.fail.to_numpy(), DF + list(TA.columns)), ("B_daily_importance", XB0, yB, DF + RF + list(TB.columns))):
        mdl = lgb.LGBMClassifier(n_estimators=200, learning_rate=0.03, num_leaves=15, min_child_samples=80, verbose=-1, random_state=20261124, importance_type="gain").fit(X0, y0)
        R[nm] = dict(sorted(zip(cols, np.round(mdl.feature_importances_ / mdl.feature_importances_.sum(), 3).tolist()), key=lambda t: -t[1]))
    R["money_at_b_dirsigned"] = {f: qtab(A.assign(Mx=A.sg * A.Mb), ("b_" + f) if f in IF else f, "Mx", "cellb", 1) for f in IF + ["d_cpos", "d_volx", "d_ext", "d_gap"]}
    Fa = E[(E.fail == 1) & E.ri_beyond1h.notna()].copy(); rr = Fa.r.to_numpy().astype(int)
    Fa["Mr"] = M[rr]; Fa["cellr"] = pd.Series(yrs[rr]).str.cat([pd.Series(band[rr]).astype(str), pd.Series(aq[rr]).astype(str), pd.Series(dvq[rr]).astype(str)], sep="_").to_numpy()
    Fa["opp"] = (Fa.nxt == 2).astype(float)
    def qtab_r(col):
        out = {}
        q = pd.qcut(Fa[col].rank(method="first"), 5, labels=False)
        for qq, gg in Fa.assign(q=q).groupby("q"):
            for dname, dval in (("failUP", 1), ("failDN", -1)):
                g2 = gg[gg.sg == dval]
                ref = Fa[Fa.sg == dval].groupby("cellr").Mr.mean()
                x = g2.Mr - g2.cellr.map(ref)
                out[f"{int(qq)}|{dname}"] = {"n": int(len(g2)), "P_opp": r3(g2.opp.mean() * 100), "M_vs_fails": r3(x.mean()), "lo": r3(gg[col].min()), "hi": r3(gg[col].max())}
        return out
    R["money_at_r"] = {f: qtab_r("ri_" + f) for f in IF}
    R["money_at_r"].update({f: qtab_r(f) for f in ["r_cpos", "r_volx", "r_vol_vs_b", "r_depth", "r_maxexc"]})
    json.dump(R, open(f"{H}/ZONE_MTF_MINE.json", "w"), indent=1, default=str)
    E.to_parquet(f"{H}/data/events_mine.parquet", index=False)
    print(json.dumps({k: R[k] for k in ("n_exits", "n_fail", "intraday_cov_b", "intraday_cov_r", "A_fail_vs_hold", "B_opp_vs_same", "A_daily_importance", "B_daily_importance")}, indent=1))


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


if __name__ == "__main__":
    main()
