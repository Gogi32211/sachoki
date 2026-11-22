"""ZONE_P34_TZL — DESCRIPTIVE, MINE 2004-12 only (user plan approved 2026-11-22 "ki aage"). Reads the persistent store
/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross (research_out/zone_pcross_store/build.py).
Events = in-zone bars (zones_v2 active, Z0 ≤ d < exit) with a P34 (open < EMA34 < close) and/or P89 cross.
Labels: P(UP) = the zone's exit side (zl = +1 vs −1; timeouts dropped; only zones whose exit ≤ 2012-12-31); money = Book21 M (Book60
market-excess, entry next open, purged to 2012-12-31). Base = every in-zone eligible bar in the same cell year × $vol-q × ATR-q × price band × position
decile in the box. lift = event − mean cell value of its events; day-cluster bootstrap CI (500).
First test: (a) in-zone P89 bars that are also P34 ≥ 80 % → BOTH not a separate axis; (b) no main P34 group (P34 k1/k2/k3+, P34-only,
P34→P89 ≤ 10 bars) with lift ≥ +1.5 pp → STOP (tables still printed, labelled). 'Interesting' = lift ≥ +3 pp, CI > 0, ≥ 7/9 years AND M ≥ +0.19, median > 0."""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
ST = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross"; LAKE_BARS = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
LO, HI = "2004-01-02", "2012-12-31"; rng = np.random.default_rng(20261124)
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)


def main():
    bk = Book21(first=LO, last=HI, hist=LAKE_BARS); n = bk.n; D = bk.D; idx = np.arange(n)
    M = bk.market_excess(); EL = bk.ok; av = bk.B["avg_vol_20d"].to_numpy(float); c = bk.c
    S = pd.read_parquet(f"{ST}/daily.parquet", filters=[("d", ">=", LO), ("d", "<=", HI)])
    Z = pd.read_parquet(f"{ST}/zones.parquet", columns=["zone", "zb_d", "zl"])
    S = S[S.zone >= 0]; S["j"] = bk.rows_of("sym", S.sym.to_numpy(), S.d.to_numpy()); S = S[(S.j >= 0)]
    S = S[EL[S.j.to_numpy()]].copy(); log("in-zone eligible bars MINE", len(S), "TZL coverage", round(S.has_tzl.mean(), 3))
    S = S.merge(Z, on="zone", how="left"); j = S.j.to_numpy()
    S["up"] = np.where((S.zl != 0) & (S.zb_d <= HI), (S.zl == 1).astype(float), np.nan)
    S["M"] = np.where(bk.in_window(j, LO, HI), M[j], np.nan)
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[EL]):
        g_ = np.flatnonzero(EL & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band)
    L500 = (pd.Series(dv).where(EL).groupby(D).rank(ascending=False).to_numpy() <= 500)
    S["pd"] = np.clip((S.zpos.fillna(0.5) * 10).astype(int), 0, 9)
    S["cell"] = S.d.str[:4] + "_" + pd.Series(dvq[j]).astype(str).to_numpy() + "_" + pd.Series(aq[j]).astype(str).to_numpy() + "_" + S.pd.astype(str) + "_b" + pd.Series(band[j]).astype(str).to_numpy()
    S["l500"] = L500[j]; S["band"] = band[j]
    S["SEQ"] = S.p89 & ~S.p34 & S.p34_age.between(1, 10)
    S["SEQ2"] = S.p34 & ~S.p89 & S.p89_age.between(1, 10)          # P89 first, then P34 within 10 bars (user 2026-11-22)
    fam = np.where(S.tz.isna(), "none", np.where(S.tz.str.startswith("T"), np.where(S.gap, "T-gap", "T"), np.where(S.tz.str.startswith("Z"), np.where(S.gap, "Z-gap", "Z"), "other")))
    S["fam"] = fam

    def row(x, name):
        r = {"group": name, "n": int(len(x))}
        if len(x) < 100:
            return r
        xu = x[x.up.notna()]; res = (xu.up - xu.cpu).to_numpy(); ud, di = np.unique(xu.d, return_inverse=True)
        s_ = np.bincount(di, res); w_ = np.bincount(di).astype(float); I = rng.integers(0, len(ud), (500, len(ud)))
        bs = s_[I].sum(1) / w_[I].sum(1); yr = pd.Series(res).groupby(xu.d.str[:4].to_numpy()).mean()
        xm = x[x.M.notna() & x.cm.notna()]; mx = (xm.M - xm.cm).to_numpy(); o_ = np.argsort(-xm.M.to_numpy())
        um, dm = np.unique(xm.d, return_inverse=True); sm = np.bincount(dm, mx); wm = np.bincount(dm).astype(float); Im = rng.integers(0, len(um), (500, len(um)))
        bm = sm[Im].sum(1) / wm[Im].sum(1); ym = pd.Series(mx).groupby(xm.d.str[:4].to_numpy()).mean()
        r.update({"days": int(x.d.nunique()), "tickers": int(x.tk.nunique()), "pUP": round(xu.up.mean() * 100, 1), "cell_pUP": round(xu.cpu.mean() * 100, 1),
                  "lift_pp": round(res.mean() * 100, 2), "ci": f"[{np.percentile(bs, 2.5) * 100:.1f}, {np.percentile(bs, 97.5) * 100:.1f}]", "yrs+": f"{int((yr > 0).sum())}/{len(yr)}",
                  "M_x": round(mx.mean(), 3), "M_ci": f"[{np.percentile(bm, 2.5):.2f}, {np.percentile(bm, 97.5):.2f}]", "M_med": round(float(np.median(mx)), 2),
                  "M_drop3": round(float(mx[o_[3:]].mean()), 3) if len(mx) > 3 else None, "M_yrs+": f"{int((ym > 0).sum())}/{len(ym)}",
                  "pos_mean": round(float(x.zpos.mean()), 2)})
        r["interesting"] = bool(r["lift_pp"] >= 3 and np.percentile(bs, 2.5) > 0 and int((yr > 0).sum()) >= 7 and r["M_x"] >= 0.19 and r["M_med"] > 0)
        return r
    out = {"note": "descriptive, MINE 2004-12 only, labels zl / Book21 M", "tables": {}}
    pd.set_option("display.width", 260); pd.set_option("display.max_columns", 30)
    for uni in ("liquid500", "all"):
        U = S[S.l500] if uni == "liquid500" else S
        U = U.assign(cpu=U.up.groupby(U.cell).transform("mean"), cm=U.M.groupby(U.cell).transform("mean"))
        zp89 = U[U.p89]; ova = float(zp89.p34.mean())
        G = {"P34 k=1": U.p34 & (U.k34 == 1), "P34 k=2": U.p34 & (U.k34 == 2), "P34 k=3+": U.p34 & (U.k34 >= 3), "P34 all": U.p34,
             "P34 only (no P89 same bar)": U.p34 & ~U.p89, "BOTH P34∧P89 same bar": U.p34 & U.p89, "P34→P89 ≤10 bars": U.SEQ, "P89→P34 ≤10 bars": U.SEQ2,
             "P34 only, no P89 ≤10 either side": U.p34 & ~U.p89 & ~U.SEQ2 & ~(U.p89_age.between(1, 10)),
             "P89 only (no P34 ≤10)": U.p89 & ~U.p34 & ~U.SEQ, "P89 k=1": U.p89 & (U.k89 == 1), "P89 k=2": U.p89 & (U.k89 == 2), "P89 k=3+": U.p89 & (U.k89 >= 3)}
        T = pd.DataFrame([row(U[m], k) for k, m in G.items()])
        main_ = T[T.group.isin(["P34 k=1", "P34 k=2", "P34 k=3+", "P34 only (no P89 same bar)", "P34→P89 ≤10 bars"])]
        stop_b = bool((main_.lift_pp.fillna(-99) < 1.5).all())
        res = {"first_test": {"a_inzone_P89_also_P34": round(ova, 3), "a_BOTH_not_separate": bool(ova >= 0.8), "b_STOP": stop_b},
               "base": {"n": int(len(U)), "pUP": round(U.up.mean() * 100, 1), "M": round(float(U.M.mean()), 3)}, "groups": T.to_dict("records")}
        print(f"\n===== {uni}  base {res['base']}  first test {res['first_test']}"); print(T.to_string(index=False))
        TZ = []
        for gname in ("P34 all", "BOTH P34∧P89 same bar", "P34→P89 ≤10 bars", "P89→P34 ≤10 bars", "P89 only (no P34 ≤10)"):
            Ug = U[G[gname]]
            for f in ("T", "T-gap", "Z", "Z-gap", "none"):
                TZ.append(row(Ug[Ug.fam == f], f"{gname} | fam {f}"))
            for cd, nn in Ug.tz.value_counts().items():
                if nn >= 300:
                    TZ.append(row(Ug[Ug.tz == cd], f"{gname} | tz {cd}"))
            for cd, nn in Ug.lsig.value_counts().items():
                if nn >= 300:
                    TZ.append(row(Ug[Ug.lsig == cd], f"{gname} | L {cd}"))
        TZ = pd.DataFrame(TZ); res["tzl"] = TZ.to_dict("records")
        print(f"\n----- {uni} TZL breakdown"); print(TZ[TZ.n >= 100].to_string(index=False))
        B = []
        for b, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
            for gname in ("P34 all", "P34→P89 ≤10 bars", "P89→P34 ≤10 bars", "BOTH P34∧P89 same bar"):
                B.append(row(U[G[gname] & (U.band == b)], f"{gname} | band {bn}"))
        B = pd.DataFrame(B); res["bands"] = B.to_dict("records"); print(f"\n----- {uni} bands"); print(B.to_string(index=False))
        out["tables"][uni] = res
    json.dump(out, open(f"{H}/ZONE_P34_TZL_MINE_seq2.json", "w"), indent=1, default=str, ensure_ascii=False); log("done")


if __name__ == "__main__":
    main()
