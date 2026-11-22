"""ZONE_EXIT_STRENGTH — DESCRIPTIVE, MINE 2004-12 only (user plan approved 2026-11-22 "ki, daiwye").
Events = zones_v2 exits (store research_features/zone_pcross/zones.parquet: zb_d, zl, zlo, zhi, ztype), exit bar b eligible (bk.ok) in
2004-01-02..2012-12-31, Book60 M entered next open after b (purged to 2012-12-31). Strength at b, all known at b's close:
  ext  = (close − box hi) / ATR for UP, (box lo − close) / ATR for DOWN — bins 0.5-0.75 / 0.75-1 / 1-1.5 / ≥1.5
  vrel = volume / avg_vol_20d(b−1) — bins <1 / 1-1.5 / 1.5-2.5 / ≥2.5
  cpos = (close − low) / (high − low) terciles (low / mid / high)
  grid: strong = ext ≥ 1 & vrel ≥ 1.5, weak = ext < 0.75 & vrel < 1.5, mid = rest
Residual r = M − cell mean of SAME-direction exits, cell = year × $vol-q × ATR-q × band × box-width tercile × zone type (ACC/REACC/OTHER/NA).
top − bottom = difference of mean residuals, day-cluster bootstrap CI (500), years top > bottom.
First test: liquid-500 UP exits — neither the ext nor the vrel ladder gives |top − bottom| ≥ 0.5 with CI excluding 0 → STOP (tables still printed).
'Interesting' = monotone ladder (or inverted-U on vrel peaking at 1.5-2.5×), top − bottom CI excluding 0, ≥ 7/9 years, same-sign median, both universes."""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
ST = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross"; LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
LO, HI = "2004-01-02", "2012-12-31"; rng = np.random.default_rng(20261124)
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)


def main():
    bk = Book21(first=LO, last=HI, hist=LAKE); n = bk.n; D = bk.D; idx = np.arange(n); M = bk.market_excess(); c = bk.c; h = bk.h; l = bk.l
    atr = bk.atrp * c; av = bk.B["avg_vol_20d"].to_numpy(float); v = bk.B["volume"].to_numpy(float); tk = np.asarray(bk.tk)
    starts = np.asarray(bk.starts); avp = np.r_[np.nan, av[:-1]]; avp[starts] = np.nan
    Z = pd.read_parquet(f"{ST}/zones.parquet", columns=["zone", "tk", "z0_d", "zlo", "zhi", "ztype", "zb_d", "zl"])
    Z = Z[(Z.zl != 0) & Z.zb_d.notna()]; Z["zb_d"] = Z.zb_d.astype(str); Z = Z[(Z.zb_d >= LO) & (Z.zb_d <= HI)]
    b = bk.rows_of("ticker", Z.tk.to_numpy(), Z.zb_d.to_numpy()); Z = Z.assign(b=b)[b >= 0]; b = Z.b.to_numpy()
    Z = Z[bk.ok[b] & bk.in_window(b, LO, HI)].copy(); b = Z.b.to_numpy(); up = Z.zl.to_numpy() == 1
    Z["dir"] = np.where(up, "UP", "DOWN"); Z["M"] = M[b]; Z["raw"] = bk.R2[b]; Z["d"] = D[b]; Z["yr"] = Z.d.str[:4]; Z["tkr"] = tk[b]
    Z["ext"] = np.where(up, c[b] - Z.zhi, Z.zlo - c[b]) / atr[b]; Z["vrel"] = v[b] / avp[b]
    rg = h[b] - l[b]; Z["cpos"] = np.where(rg > 0, (c[b] - l[b]) / rg, np.nan)
    Z["ext_bin"] = pd.cut(Z.ext, [-9, 0.75, 1.0, 1.5, 99], labels=["0.5-0.75", "0.75-1", "1-1.5", ">=1.5"]).astype(str)
    Z["vrel_bin"] = pd.cut(Z.vrel, [-1, 1.0, 1.5, 2.5, 1e9], labels=["<1x", "1-1.5x", "1.5-2.5x", ">=2.5x"]).astype(str)
    Z["cpos_bin"] = pd.cut(Z.cpos, [-0.01, 1 / 3, 2 / 3, 1.01], labels=["low", "mid", "high"]).astype(str)
    Z["grid"] = np.where((Z.ext >= 1) & (Z.vrel >= 1.5), "strong", np.where((Z.ext < 0.75) & (Z.vrel < 1.5), "weak", "mid"))
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[bk.ok]):
        g_ = np.flatnonzero(bk.ok & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band); L500 = (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False).to_numpy() <= 500)
    Z["band"] = band[b]; Z["l500"] = L500[b]
    bw = ((Z.zhi - Z.zlo) / c[b]).to_numpy(); Z["bw"] = pd.Series(bw).groupby(Z.yr.to_numpy()).transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=False)).to_numpy()
    Z["cell"] = Z.dir + "_" + Z.yr + "_" + pd.Series(dvq[b]).astype(str).to_numpy() + "_" + pd.Series(aq[b]).astype(str).to_numpy() + "_" + Z.band.astype(str) + "_" + Z.bw.astype(str) + "_" + Z.ztype.astype(str)
    log("exits", Z.dir.value_counts().to_dict(), "liquid-500", int(Z.l500.sum()))
    LAD = {"ext_bin": ["0.5-0.75", "0.75-1", "1-1.5", ">=1.5"], "vrel_bin": ["<1x", "1-1.5x", "1.5-2.5x", ">=2.5x"], "cpos_bin": ["low", "mid", "high"], "grid": ["weak", "mid", "strong"]}

    def boot(a, bb):
        x = pd.concat([a.assign(s=1.0), bb.assign(s=-1.0)]); ud, di = np.unique(x.d, return_inverse=True)
        pa = np.bincount(di, (x.s > 0) * x.r); na = np.bincount(di, (x.s > 0).astype(float)); pb = np.bincount(di, (x.s < 0) * x.r); nb = np.bincount(di, (x.s < 0).astype(float))
        I = rng.integers(0, len(ud), (500, len(ud))); bs = pa[I].sum(1) / np.maximum(na[I].sum(1), 1) - pb[I].sum(1) / np.maximum(nb[I].sum(1), 1)
        return round(float(a.r.mean() - bb.r.mean()), 3), [round(float(np.percentile(bs, 2.5)), 2), round(float(np.percentile(bs, 97.5)), 2)]

    def ladder(U, col):
        rows = []
        for lv in LAD[col]:
            x = U[U[col] == lv]
            if len(x) < 30:
                rows.append({"level": lv, "n": len(x)}); continue
            yr = x.groupby("yr").r.mean(); o_ = np.argsort(-x.M.to_numpy())
            rows.append({"level": lv, "n": len(x), "days": x.d.nunique(), "raw60": round(x.raw.mean(), 2), "raw_med": round(x.raw.median(), 2), "M": round(x.M.mean(), 3),
                         "resid": round(x.r.mean(), 3), "resid_med": round(x.r.median(), 2), "drop3": round(float(x.r.to_numpy()[o_[3:]].mean()), 3), "yrs+": f"{int((yr > 0).sum())}/{len(yr)}"})
        top, bot = U[U[col] == LAD[col][-1]], U[U[col] == LAD[col][0]]
        diff, ci = boot(top[["d", "r"]], bot[["d", "r"]]) if len(top) >= 30 and len(bot) >= 30 else (None, None)
        yd = (top.groupby("yr").r.mean() - bot.groupby("yr").r.mean()).dropna()
        res_ = [r_["resid"] for r_ in rows if "resid" in r_]
        mono = len(res_) == len(LAD[col]) and (all(np.diff(res_) >= 0) or all(np.diff(res_) <= 0))
        return {"rows": rows, "top_minus_bottom": diff, "ci": ci, "yrs_top>bottom": f"{int((yd > 0).sum())}/{len(yd)}", "monotone": bool(mono),
                "med_top_minus_bottom": None if diff is None else round(float(top.r.median() - bot.r.median()), 2)}
    out = {"note": "descriptive MINE 2004-12", "tables": {}}
    pd.set_option("display.width", 220)
    for uni in ("liquid500", "all"):
        res = {}
        for dr in ("UP", "DOWN"):
            U = Z[(Z.dir == dr) & (Z.l500 if uni == "liquid500" else True)].copy(); U["r"] = U.M - U.groupby("cell").M.transform("mean")
            R = {"n": int(len(U)), "M_all": round(float(U.M.mean()), 3), "raw_all": round(float(U.raw.mean()), 2)}
            for col in LAD:
                R[col] = ladder(U, col)
                print(f"\n=== {uni} · {dr} · {col}  n {len(U):,}  top−bottom {R[col]['top_minus_bottom']} {R[col]['ci']} yrs {R[col]['yrs_top>bottom']} mono {R[col]['monotone']} med {R[col]['med_top_minus_bottom']}")
                print(pd.DataFrame(R[col]["rows"]).to_string(index=False))
            if dr == "UP":
                R["bands"] = {}
                for bb_, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
                    Ub = U[U.band == bb_]
                    R["bands"][bn] = {c_: {k: ladder(Ub, c_)[k] for k in ("top_minus_bottom", "ci", "yrs_top>bottom", "monotone")} for c_ in ("ext_bin", "vrel_bin", "grid")}
                print(f"--- {uni} UP bands", json.dumps(R["bands"]))
            res[dr] = R
        out["tables"][uni] = res
    U5 = out["tables"]["liquid500"]["UP"]
    passes = [col for col in ("ext_bin", "vrel_bin") if U5[col]["top_minus_bottom"] is not None and abs(U5[col]["top_minus_bottom"]) >= 0.5
              and (U5[col]["ci"][0] > 0 or U5[col]["ci"][1] < 0)]
    out["first_test"] = {"passing_ladders": passes, "STOP": not passes}; log("first test", out["first_test"])
    json.dump(out, open(f"{H}/ZONE_EXIT_STRENGTH_MINE.json", "w"), indent=1, default=str, ensure_ascii=False)


if __name__ == "__main__":
    main()
