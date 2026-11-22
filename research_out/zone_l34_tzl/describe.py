"""ZONE_L34_TZL — DESCRIPTIVE, MINE 2004-12 only (user plan approved 2026-11-22 "ki, daiwye"). Store: research_features/zone_pcross.
L34 = l_sig 'L34' (VSA lines L3 & L4). Colour red = close < open, green = close > open. k = L34 bars counted from Z0−19 through t inside
the zone. Events = in-zone eligible bars (zones_v2 active, Z0 ≤ d < exit). Labels: P(UP) = zone exit side (zl ±1, timeouts dropped,
exit ≤ 2012-12-31); money = Book21 M (Book60 market-excess, entry next open, purged to 2012-12-31). Base = every in-zone eligible bar in
the same cell year × $vol-q × ATR-q × price band × position decile. lift = event − mean cell value of its events; day-cluster CI 500.
(a) composition (no outcomes): L34 / red-L34 share in zone vs out of zone, by k. (b) STOP: no main group on liquid-500 with lift ≥ +1.5 pp
or M ≥ +0.19 with median > 0. 'Interesting' = (lift ≥ +3 pp, CI > 0, ≥ 7/9) OR (M ≥ +0.19, M CI > 0, median > 0)."""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
ST = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross"; LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
LO, HI = "2004-01-02", "2012-12-31"; rng = np.random.default_rng(20261124)
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)


def main():
    bk = Book21(first=LO, last=HI, hist=LAKE); n = bk.n; D = bk.D; idx = np.arange(n); M = bk.market_excess(); EL = bk.ok; c = bk.c; o = bk.o
    av = bk.B["avg_vol_20d"].to_numpy(float); tkf = np.asarray(bk.tk)
    starts = np.asarray(bk.starts, np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    S = pd.read_parquet(f"{ST}/daily.parquet", columns=["sym", "d", "lsig", "tz", "p89", "p34", "zone", "zpos"], filters=[("d", "<=", HI)])
    j = bk.rows_of("sym", S.sym.to_numpy(), S.d.to_numpy()); k_ = j >= 0; S = S[k_]; j = j[k_]
    LS = np.full(n, None, object); TZ = np.full(n, None, object); P89 = np.zeros(n, bool); ZN = np.full(n, -1, np.int64); ZP = np.full(n, np.nan)
    LS[j] = S.lsig.astype(object).to_numpy(); TZ[j] = S.tz.astype(object).to_numpy(); P89[j] = S.p89.to_numpy(); ZN[j] = S.zone.to_numpy(); ZP[j] = S.zpos.to_numpy(); del S
    L34 = LS == "L34"; RED = c < o; GRN = c > o
    first = np.zeros(n, bool); first[starts] = True
    prevL34 = np.r_[False, L34[:-1]] & ~first; prevTZ = np.r_[None, TZ[:-1]]; prevTZ[starts] = None

    def last_before(flag):
        p = np.where(flag, idx, -1).astype(float); p[p < 0] = np.nan
        lp = pd.Series(p).groupby(sid).ffill().to_numpy(); lp = np.r_[np.nan, lp[:-1]]; lp[starts] = np.nan; return idx - lp
    age89 = last_before(P89); age34 = last_before(L34)
    Z = pd.read_parquet(f"{ST}/zones.parquet", columns=["zone", "tk", "z0_d", "zb_d", "zl"])
    z0row = bk.rows_of("ticker", Z.tk.to_numpy(), Z.z0_d.to_numpy()); s0 = np.maximum(z0row - 19, 0)
    cL = np.r_[0, np.cumsum(L34)]
    inz = (ZN >= 0) & EL & (D >= LO); r = np.flatnonzero(inz); zz = ZN[r]
    E = pd.DataFrame({"j": r, "zone": zz, "d": D[r], "tk": tkf[r], "M": np.where(bk.in_window(r, LO, HI), M[r], np.nan),
                      "L34": L34[r], "red": RED[r], "grn": GRN[r], "kL": cL[r + 1] - cL[s0[zz]], "tz": TZ[r], "ls": LS[r], "prevL34": prevL34[r],
                      "prevZ": pd.Series(prevTZ[r]).fillna("").str.startswith("Z").to_numpy(), "p89": P89[r], "age89": age89[r], "age34": age34[r], "zpos": ZP[r]})
    zl = Z.zl.to_numpy()[zz]; zb = Z.zb_d.astype(object).to_numpy()[zz]
    E["up"] = np.where((zl != 0) & (pd.Series(zb).fillna("9999").to_numpy() <= HI), (zl == 1).astype(float), np.nan)
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[EL]):
        g_ = np.flatnonzero(EL & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band); L500 = (pd.Series(dv).where(EL).groupby(D).rank(ascending=False).to_numpy() <= 500)
    E["pd"] = np.clip((E.zpos.fillna(0.5) * 10).astype(int), 0, 9); E["band"] = band[r]; E["l500"] = L500[r]
    E["cell"] = E.d.str[:4] + "_" + pd.Series(dvq[r]).astype(str).to_numpy() + "_" + pd.Series(aq[r]).astype(str).to_numpy() + "_" + E.pd.astype(str) + "_b" + E.band.astype(str)
    log("in-zone eligible bars", len(E), "L34", int(E.L34.sum()), "red", int((E.L34 & E.red).sum()))
    # ---- (a) composition, no outcomes
    allE = EL & (D >= LO)
    comp = {}
    for uni, U in (("liquid500", L500), ("all", np.ones(n, bool))):
        a_in = allE & U & (ZN >= 0); a_out = allE & U & (ZN < 0)
        comp[uni] = {"L34_share_in_zone": round(float(L34[a_in].mean()), 4), "L34_share_out": round(float(L34[a_out].mean()), 4),
                     "red_share_of_L34_in_zone": round(float(RED[a_in & L34].mean()), 4), "red_share_of_L34_out": round(float(RED[a_out & L34].mean()), 4),
                     "by_k": {str(kk): {"n": int(((E.kL == kk) if kk < 4 else (E.kL >= 4))[E.L34 & (E.l500 if uni == "liquid500" else True)].sum()),
                                        "red_share": round(float(E[E.L34 & (E.l500 if uni == "liquid500" else True) & ((E.kL == kk) if kk < 4 else (E.kL >= 4))].red.mean()), 3)}
                              for kk in (1, 2, 3, 4)},
                     "tz_on_L34_in_zone_top": E[E.L34 & (E.l500 if uni == "liquid500" else True)].tz.fillna("—").value_counts(normalize=True).head(10).round(3).to_dict()}
    print("COMPOSITION", json.dumps(comp, indent=1, ensure_ascii=False), flush=True)

    def row(x, name):
        rr = {"group": name, "n": int(len(x))}
        if len(x) < 100:
            return rr
        xu = x[x.up.notna()]; res = (xu.up - xu.cpu).to_numpy(); ud, di = np.unique(xu.d, return_inverse=True)
        s_ = np.bincount(di, res); w_ = np.bincount(di).astype(float); I = rng.integers(0, len(ud), (500, len(ud)))
        bs = s_[I].sum(1) / w_[I].sum(1); yr = pd.Series(res).groupby(xu.d.str[:4].to_numpy()).mean()
        xm = x[x.M.notna() & x.cm.notna()]; mx = (xm.M - xm.cm).to_numpy(); o_ = np.argsort(-xm.M.to_numpy())
        um, dm = np.unique(xm.d, return_inverse=True); sm = np.bincount(dm, mx); wm = np.bincount(dm).astype(float); Im = rng.integers(0, len(um), (500, len(um)))
        bm = sm[Im].sum(1) / wm[Im].sum(1); ym = pd.Series(mx).groupby(xm.d.str[:4].to_numpy()).mean()
        rr.update({"days": int(x.d.nunique()), "tickers": int(x.tk.nunique()), "pUP": round(xu.up.mean() * 100, 1), "cell_pUP": round(xu.cpu.mean() * 100, 1),
                   "lift_pp": round(res.mean() * 100, 2), "ci": f"[{np.percentile(bs, 2.5) * 100:.1f}, {np.percentile(bs, 97.5) * 100:.1f}]", "yrs+": f"{int((yr > 0).sum())}/{len(yr)}",
                   "M_x": round(mx.mean(), 3), "M_ci": f"[{np.percentile(bm, 2.5):.2f}, {np.percentile(bm, 97.5):.2f}]", "M_med": round(float(np.median(mx)), 2),
                   "M_drop3": round(float(mx[o_[3:]].mean()), 3) if len(mx) > 3 else None, "M_yrs+": f"{int((ym > 0).sum())}/{len(ym)}", "pos": round(float(x.zpos.mean()), 2)})
        rr["interesting"] = bool((rr["lift_pp"] >= 3 and np.percentile(bs, 2.5) > 0 and int((yr > 0).sum()) >= 7) or
                                 (rr["M_x"] >= 0.19 and np.percentile(bm, 2.5) > 0 and rr["M_med"] > 0))
        return rr
    out = {"note": "descriptive, MINE 2004-12 only", "composition": comp, "tables": {}}
    pd.set_option("display.width", 260); pd.set_option("display.max_columns", 30)
    for uni in ("liquid500", "all"):
        U = E[E.l500] if uni == "liquid500" else E
        U = U.assign(cpu=U.up.groupby(U.cell).transform("mean"), cm=U.M.groupby(U.cell).transform("mean"))
        R_, G_ = U.L34 & U.red, U.L34 & U.grn
        GR = {"L34 all": U.L34, "L34 red": R_, "L34 green": G_,
              "L34 red k=1": R_ & (U.kL == 1), "L34 red k=2": R_ & (U.kL == 2), "L34 red k=3+": R_ & (U.kL >= 3),
              "L34 green k=1": G_ & (U.kL == 1), "L34 green k=2": G_ & (U.kL == 2), "L34 green k=3+": G_ & (U.kL >= 3),
              "L34→L34 (prior bar L34)": U.L34 & U.prevL34, "L34→L34 Z→T1": U.L34 & U.prevL34 & U.prevZ & U.tz.fillna("").isin(["T1", "T1G"]),
              "L34 ∧ P89 same bar": U.L34 & U.p89, "P89→L34 ≤10": U.L34 & ~U.p89 & U.age89.between(1, 10),
              "L34→P89 ≤10 (P89 bar)": U.p89 & ~U.L34 & U.age34.between(1, 10), "P89 no L34 ≤10": U.p89 & ~U.L34 & ~U.age34.between(1, 10),
              "ref L46": U.ls == "L46", "ref L12": U.ls == "L12", "ref L3": U.ls == "L3", "ref L25": U.ls == "L25", "ref L5": U.ls == "L5"}
        T = pd.DataFrame([row(U[m], k) for k, m in GR.items()])
        main_ = T[T.group.isin(["L34 red k=1", "L34 red k=2", "L34 red k=3+", "L34 green", "L34→L34 (prior bar L34)", "L34 ∧ P89 same bar"])]
        stop = bool(((main_.lift_pp.fillna(-99) < 1.5) & ~((main_.M_x.fillna(-99) >= 0.19) & (main_.M_med.fillna(-99) > 0))).all())
        res = {"STOP_b": stop, "base": {"n": int(len(U)), "pUP": round(U.up.mean() * 100, 1), "M": round(float(U.M.mean()), 3)}, "groups": T.to_dict("records")}
        print(f"\n===== {uni}  base {res['base']}  STOP_b {stop}"); print(T.to_string(index=False))
        TZt = []
        for gname in ("L34 red", "L34 green", "L34→L34 (prior bar L34)"):
            Ug = U[GR[gname]]
            for cd, nn in Ug.tz.value_counts().items():
                if nn >= 300:
                    TZt.append(row(Ug[Ug.tz == cd], f"{gname} | tz {cd}"))
        TZt = pd.DataFrame(TZt); res["tz"] = TZt.to_dict("records"); print(f"\n----- {uni} TZ on L34"); print(TZt.to_string(index=False))
        B = []
        for b, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
            for gname in ("L34 red", "L34 green", "L34→L34 (prior bar L34)", "P89→L34 ≤10"):
                B.append(row(U[GR[gname] & (U.band == b)], f"{gname} | band {bn}"))
        B = pd.DataFrame(B); res["bands"] = B.to_dict("records"); print(f"\n----- {uni} bands"); print(B.to_string(index=False))
        out["tables"][uni] = res
    json.dump(out, open(f"{H}/ZONE_L34_TZL_MINE.json", "w"), indent=1, default=str, ensure_ascii=False); log("done")


if __name__ == "__main__":
    main()
