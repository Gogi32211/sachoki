"""ZONE_HEAVY_BREAKDOWN_V1 — sealed test (spec.json / SPEC.md).
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/zone_heavy_breakdown_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]; SIDE = -1
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"; ST = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross"


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1], hist=LAKE); n = bk.n; D = bk.D; idx = np.arange(n); tk = np.asarray(bk.tk)
    c = bk.c; h = bk.h; l = bk.l; atr = bk.atrp * c; av = bk.B["avg_vol_20d"].to_numpy(float); v = bk.B["volume"].to_numpy(float)
    starts = np.asarray(bk.starts, np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); st_of = starts[sid]
    avp = np.r_[np.nan, av[:-1]]; avp[starts] = np.nan
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[bk.ok]):
        g_ = np.flatnonzero(bk.ok & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band); L500 = (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False).to_numpy() <= 500)
    W = {w: bk.in_window(idx, a, b) & bk.ok for w, (a, b) in WIN.items()}
    # ---- DOWN exits
    Z = pd.read_parquet(f"{ST}/zones.parquet", columns=["zone", "tk", "zlo", "zhi", "ztype", "zb_d", "zl"]); Z = Z[(Z.zl == -1) & Z.zb_d.notna()].copy()
    Z["zb_d"] = Z.zb_d.astype(str); b = bk.rows_of("ticker", Z.tk.to_numpy(), Z.zb_d.to_numpy()); Z = Z.assign(b=b)[b >= 0].copy(); b = Z.b.to_numpy()
    Z["vrel"] = v[b] / avp[b]; Z["ext"] = (Z.zlo - c[b]) / atr[b]; rg = h[b] - l[b]; Z["cpos"] = np.where(rg > 0, (c[b] - l[b]) / rg, np.nan)
    Z["yr"] = yrs[b]; bw = ((Z.zhi - Z.zlo) / c[b]).to_numpy()
    Z["bw"] = pd.Series(bw).groupby(Z.yr.to_numpy()).transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=False)).to_numpy()
    Z["cell"] = Z.yr + "_" + pd.Series(dvq[b]).astype(str).to_numpy() + "_" + pd.Series(aq[b]).astype(str).to_numpy() + "_" + pd.Series(band[b]).astype(str).to_numpy() + "_" + Z.bw.astype(str) + "_" + Z.ztype.astype(str)
    Z["HEAVY"] = Z.vrel >= 2.5; Z["LIGHT"] = Z.vrel < 1.0
    HEAVYB = np.zeros(n, bool); HEAVYB[b[Z.HEAVY.to_numpy()]] = True
    csH = np.r_[0, np.cumsum(HEAVYB)]; lo5 = np.maximum(idx - 5, st_of); AFTER_H = (csH[idx + 1] - csH[lo5]) > 0     # a heavy DOWN exit in t−5..t
    # ---- hist Edge fires
    F = pd.concat([pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"), pd.read_parquet(f"{RO}/edge_hist_v2/fires.parquet")]).drop_duplicates()
    F["d"] = F.d.astype(str).str[:10]; jf = bk.rows_of("sym", F.ticker.to_numpy(), F.d.to_numpy()); F = F.assign(j=jf)[jf >= 0].copy()
    P = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet"); P["d"] = P.d.astype(str).str[:10]; P = P[P.d >= "2022-01-03"]
    P = P.assign(setup=P.codes.str.split(" ")).explode("setup"); P = P[P.setup.fillna("") != ""]
    jp = bk.rows_of("sym", P.ticker.to_numpy(), P.d.to_numpy()); P = P.assign(j=jp)[jp >= 0][["setup", "j", "d"]]
    FE = pd.concat([F[["setup", "j", "d"]], P], ignore_index=True)
    # ---- first test (a), outcome-free
    bv = Z[W["VERIFY"][b]] if False else None
    vz = Z[W["VERIFY"][Z.b.to_numpy()] & L500[Z.b.to_numpy()]]
    fv = np.unique(F.j.to_numpy()[W["VERIFY"][F.j.to_numpy()]]); share = float(AFTER_H[fv].mean()) if len(fv) else 0.0
    FA = {"VERIFY_l500_HEAVY": int(vz.HEAVY.sum()), "VERIFY_l500_LIGHT": int(vz.LIGHT.sum()), "VERIFY_fire_rows": int(len(fv)), "share_fires_after_heavy": r3(share)}
    FA["STOP_a"] = bool(FA["VERIFY_l500_HEAVY"] < SPEC["first_test_min_n"] or FA["VERIFY_l500_LIGHT"] < SPEC["first_test_min_n"]); FA["H2_dropped"] = bool(share < SPEC["first_test_h2_share"])
    res = {"spec": f"seal {SEAL}", "first_test": FA, "tests": {}, "descriptive": {}}
    def save():
        json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
    save(); log("first test (a)", FA)
    M = bk.market_excess(); Z["M"] = M[b]; Z["d"] = D[b]; Z["tkr"] = tk[b]

    def h1(U, w):
        U = U[W[w][U.b.to_numpy()]].copy(); U = U[np.isfinite(U.M)]; U["x"] = U.M - U.groupby("cell").M.transform("mean")
        Hh, Ll = U[U.HEAVY], U[U.LIGHT]
        if len(Hh) < 20 or len(Ll) < 20:
            return {"n_heavy": int(len(Hh)), "n_light": int(len(Ll))}
        N = len(Hh) + len(Ll); y = np.r_[Hh.x.to_numpy() * N / len(Hh), -Ll.x.to_numpy() * N / len(Ll)]; dd = np.r_[Hh.d.to_numpy(), Ll.d.to_numpy()]
        yd = (Hh.groupby("yr").x.mean() - Ll.groupby("yr").x.mean()).dropna()
        return {"diff": r3(Hh.x.mean() - Ll.x.mean()), "heavy_x": r3(Hh.x.mean()), "light_x": r3(Ll.x.mean()), "median_diff": r3(Hh.x.median() - Ll.x.median()),
                "n_heavy": int(len(Hh)), "n_light": int(len(Ll)), "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(np.r_[Hh.tkr, Ll.tkr]))),
                "block_bound": r3(block_bound(y, dd, ALPHA, SIDE)), "day_bound": r3(day_bound(y, dd, ALPHA, SIDE)), "years_neg": f"{int((yd < 0).sum())}/{len(yd)}",
                "years": yd.round(3).to_dict(), "heavy_raw60": r3(np.nanmean(bk.R2[Hh.b])), "light_raw60": r3(np.nanmean(bk.R2[Ll.b]))}

    def verdict(T, key, med):
        V = T["VERIFY"]
        if V.get(key) is None:
            return "NULL (too few)"
        sup = (V[key] <= -0.5 and V["block_bound"] < 0 and V[med] < 0 and int(V["years_neg"].split("/")[0]) >= 6 and V["days"] >= 200 and V["tickers"] >= 100)
        return "SUPPORTED" if sup else "WEAK" if V[key] <= -0.19 and V["day_bound"] < 0 else "NULL"
    ZL = Z[L500[Z.b.to_numpy()]]
    T1 = {w: h1(ZL, w) for w in WIN}; v1 = T1["VERIFY"].get("diff"); stop_b = v1 is None or v1 > SPEC["first_test_threshold"]
    res["first_test"].update({"b_VERIFY_H1": v1, "STOP_b": bool(stop_b)}); stop = FA["STOP_a"] or stop_b
    T1["verdict"] = ("NULL (first-test STOP: power)" if FA["STOP_a"] else "NULL (first-test STOP)") if stop else verdict(T1, "diff", "median_diff")
    res["tests"]["H1"] = T1; save(); log("H1", T1["verdict"], {w: {k: T1[w].get(k) for k in ("diff", "median_diff", "n_heavy", "n_light", "block_bound", "day_bound", "years_neg")} for w in WIN})

    def h2(w, sub=None):
        E = FE[W[w][FE.j.to_numpy()]].copy()
        if sub is not None:
            E = E[E.setup.isin(sub)]
        E["M"] = M[E.j.to_numpy()]; E = E[np.isfinite(E.M)]; E["aft"] = AFTER_H[E.j.to_numpy()]
        E["cell"] = E.d + "_" + pd.Series(band[E.j.to_numpy()]).astype(str).to_numpy() + "_" + pd.Series(aq[E.j.to_numpy()]).astype(str).to_numpy() + "_" + E.setup.astype(str)
        cm = E[~E.aft].groupby("cell").M.mean(); X = E[E.aft].copy(); X["x"] = X.M - X.cell.map(cm); X = X[X.x.notna()]
        if len(X) < 20:
            return {"n": int(len(X))}
        dd = X.d.to_numpy(); yd = X.groupby(X.d.str[:4]).x.mean(); o_ = np.argsort(X.M.to_numpy())
        return {"mean": r3(X.x.mean()), "median": r3(X.x.median()), "n": int(len(X)), "days": int(X.d.nunique()), "tickers": int(len(np.unique(tk[X.j.to_numpy()]))),
                "block_bound": r3(block_bound(X.x.to_numpy(), dd, ALPHA, SIDE)), "day_bound": r3(day_bound(X.x.to_numpy(), dd, ALPHA, SIDE)),
                "drop_worst3": r3(X.x.to_numpy()[o_[3:]].mean()), "years_neg": f"{int((yd < 0).sum())}/{len(yd)}", "by_setup_top": X.groupby("setup").x.agg(["size", "mean"]).sort_values("size", ascending=False).head(10).round(2).reset_index().values.tolist()}
    if stop or FA["H2_dropped"]:
        res["tests"]["H2"] = {"verdict": "NULL (H2 dropped: < 2 % of fires after a heavy breakdown)" if FA["H2_dropped"] else "NULL (first-test STOP — not read)"}
    else:
        T2 = {w: h2(w) for w in WIN}; T2["verdict"] = verdict(T2, "mean", "median"); res["tests"]["H2"] = T2
        log("H2", T2["verdict"], {w: {k: T2[w].get(k) for k in ("mean", "median", "n", "days", "block_bound", "day_bound", "years_neg")} for w in WIN})
    save()
    DS = res["descriptive"]
    DS["H1_full_universe"] = {w: h1(Z, w) for w in WIN}
    for lo_, hi_, nm in ((-1, 1, "<1x"), (1, 1.5, "1-1.5x"), (1.5, 2.5, "1.5-2.5x"), (2.5, 1e9, ">=2.5x")):
        for w in ("MINE", "VERIFY", "HOLDOUT"):
            U = ZL[W[w][ZL.b.to_numpy()]].copy(); U = U[np.isfinite(U.M)]; U["x"] = U.M - U.groupby("cell").M.transform("mean"); m = (U.vrel >= lo_) & (U.vrel < hi_)
            DS.setdefault("vol_ladder_l500", {}).setdefault(nm, {})[w] = {"n": int(m.sum()), "x": r3(U.x[m].mean()), "x_med": r3(U.x[m].median()), "raw60": r3(np.nanmean(bk.R2[U.b[m]]))}
    for lo_, hi_, nm in ((-9, 0.75, "0.5-0.75"), (0.75, 1, "0.75-1"), (1, 1.5, "1-1.5"), (1.5, 99, ">=1.5")):
        for w in ("MINE", "VERIFY", "HOLDOUT"):
            U = ZL[W[w][ZL.b.to_numpy()]].copy(); U = U[np.isfinite(U.M)]; U["x"] = U.M - U.groupby("cell").M.transform("mean"); m = (U.ext >= lo_) & (U.ext < hi_)
            DS.setdefault("ext_ladder_l500", {}).setdefault(nm, {})[w] = {"n": int(m.sum()), "x": r3(U.x[m].mean()), "x_med": r3(U.x[m].median())}
    for bb_, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
        DS[f"H1_l500_band_{bn}"] = {w: h1(ZL[band[ZL.b.to_numpy()] == bb_], w) for w in ("VERIFY", "HOLDOUT")}
    for t_ in ("ACC", "REACC", "OTHER"):
        DS[f"H1_l500_ztype_{t_}"] = {w: h1(ZL[ZL.ztype == t_], w) for w in ("VERIFY", "HOLDOUT")}
    if not FA["H2_dropped"]:
        DS["H2_all_windows_if_not_tested"] = None if not stop else {w: h2(w) for w in WIN}
    for kk, vv in DS.items():
        log(kk, vv)
    save(); log("done", {hh: t["verdict"] for hh, t in res["tests"].items()})


if __name__ == "__main__":
    main()
