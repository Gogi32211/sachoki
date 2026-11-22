"""ZONE_EMA_COIL — DESCRIPTIVE, MINE 2004-12 only (user plan approved 2026-11-22 "ki, daiwye"). Store research_features/zone_pcross.
Unit: one zones_v2 zone at a fixed checkpoint t = Z0 + 10 and (separately) Z0 + 20, if the zone is still active at t.
coil = |EMA34 − EMA89| / box width at t (quintiles within year, q1 = tightest); e89in = EMA89 inside the box; e34up = EMA34 > EMA89.
Outcomes: up = exit side (zl ±1, exit ≤ 2012-12-31, timeouts dropped); bars_to_exit = exit bar − t; exit_run = max excursion in the exit
direction over the 20 bars after the exit bar, in ATR(at exit) units beyond the box; mag20 = (max high − min low over t+1..t+20) / ATR(t)
(direction-free, all zones); M = Book21 Book60 market-excess entered next open after t (purged). Every outcome is residualised on the cell
year × $vol-q × ATR-q × band × box-width tercile × box-position tercile (same checkpoint). q1 − q5 = difference of mean residuals,
day-cluster bootstrap CI (500). First test: (a) share of q1 zones with a 🧊Coil-Floor hist fire within ±10 bars of t ≥ 0.80 → STOP;
(b) |q1 − q5| below 1.5 pp P(UP), 0.25 ATR exit_run, 0.19 M — all three, on liquid-500 → STOP."""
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
    atr = bk.atrp * c; av = bk.B["avg_vol_20d"].to_numpy(float); tk = np.asarray(bk.tk); eos = bk.ends_of
    S = pd.read_parquet(f"{ST}/daily.parquet", columns=["sym", "d", "ema34", "ema89", "zone", "zlo", "zhi", "zpos", "zage", "ztype"],
                        filters=[("d", ">=", LO), ("d", "<=", HI), ("zage", "in", [10, 20])])
    S = S[S.zone >= 0].copy(); S["j"] = bk.rows_of("sym", S.sym.to_numpy(), S.d.to_numpy()); S = S[S.j >= 0]; S = S[bk.ok[S.j.to_numpy()]].copy()
    Z = pd.read_parquet(f"{ST}/zones.parquet", columns=["zone", "tk", "zb_d", "zl"]); S = S.merge(Z, on="zone", how="left")
    j = S.j.to_numpy(); w = (S.zhi - S.zlo).to_numpy(float)
    S["coil"] = np.abs(S.ema34 - S.ema89).to_numpy(float) / np.where(w > 0, w, np.nan)
    S["e89in"] = (S.ema89 >= S.zlo) & (S.ema89 <= S.zhi); S["e34up"] = S.ema34 > S.ema89
    zb = bk.rows_of("ticker", S.tk_y.to_numpy() if "tk_y" in S else S.tk.to_numpy(), S.zb_d.astype(object).fillna("0000").astype(str).to_numpy())
    ok_ex = (zb >= 0) & (S.zb_d.astype(object).fillna("9999").astype(str).to_numpy() <= HI) & (S.zl.to_numpy() != 0)
    S["up"] = np.where(ok_ex, (S.zl == 1).astype(float), np.nan); S["bars_to_exit"] = np.where(ok_ex, zb - j, np.nan)
    run = np.full(len(S), np.nan)
    for i in np.flatnonzero(ok_ex):
        b = zb[i]; e = min(b + 21, eos[b])
        if e - b < 21 or D[e - 1] > HI:
            continue
        run[i] = ((h[b + 1:e].max() - S.zhi.iat[i]) if S.zl.iat[i] == 1 else (S.zlo.iat[i] - l[b + 1:e].min())) / atr[b]
    S["exit_run"] = run
    e20 = np.minimum(j + 21, eos[j]); mag = np.full(len(S), np.nan)
    for i in range(len(S)):
        jj = j[i]
        if e20[i] - jj == 21 and D[e20[i] - 1] <= HI:
            mag[i] = (h[jj + 1:e20[i]].max() - l[jj + 1:e20[i]].min()) / atr[jj]
    S["mag20"] = mag; S["M"] = np.where(bk.in_window(j, LO, HI), M[j], np.nan)
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[bk.ok]):
        g_ = np.flatnonzero(bk.ok & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band); L500 = (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False).to_numpy() <= 500)
    S["yr"] = S.d.str[:4]; S["l500"] = L500[j]; S["band"] = band[j]
    S["bw"] = S.groupby(["zage", "yr"]).apply(lambda g: pd.Series(pd.qcut((w[g.index] / c[g.j]).argsort().argsort(), 3, labels=False), index=g.index)).reset_index(level=[0, 1], drop=True)
    S["pt"] = np.clip((S.zpos.fillna(0.5) * 3).astype(int), 0, 2)
    S["cell"] = S.zage.astype(str) + "_" + S.yr + "_" + pd.Series(dvq[j]).astype(str).to_numpy() + "_" + pd.Series(aq[j]).astype(str).to_numpy() + "_" + S.band.astype(str) + "_" + S.bw.astype(str) + "_" + S.pt.astype(str)
    S["cq"] = S.groupby(["zage", "yr"]).coil.transform(lambda s: pd.qcut(s.rank(method="first"), 5, labels=False) + 1)
    # first test (a): Coil-Floor overlap for q1
    F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"); F = F[F.setup == "🧊Coil-Floor"]; F["d"] = F.d.astype(str).str[:10]
    jf = bk.rows_of("sym", F.ticker.to_numpy(), F.d.to_numpy()); CF = np.zeros(n, bool); CF[jf[jf >= 0]] = True
    cs = np.r_[0, np.cumsum(CF)]; sid = np.repeat(np.arange(len(bk.starts)), np.diff(np.r_[bk.starts, n])); st = np.asarray(bk.starts)[sid]
    lo_ = np.maximum(j - 10, st[j]); hi_ = np.minimum(j + 11, eos[j]); S["cf10"] = (cs[hi_] - cs[lo_]) > 0
    out = {"note": "descriptive MINE 2004-12", "first_test": {}, "tables": {}}
    for cp in (10, 20):
        q1 = S[(S.zage == cp) & (S.cq == 1)]
        out["first_test"][f"a_CoilFloor_share_q1_cp{cp}"] = round(float(q1.cf10.mean()), 3)
    log("first test (a)", out["first_test"])
    OUTC = ("up", "exit_run", "bars_to_exit", "mag20", "M")

    def boot_diff(a, b):
        """mean(a.r) − mean(b.r), resampling days jointly."""
        x = pd.concat([a.assign(s=1.0), b.assign(s=-1.0)]); x = x[x.r.notna()]
        if (x.s > 0).sum() < 30 or (x.s < 0).sum() < 30:
            return None, None
        ud, di = np.unique(x.d, return_inverse=True); pa = np.bincount(di, (x.s > 0) * x.r); na = np.bincount(di, (x.s > 0).astype(float))
        pb = np.bincount(di, (x.s < 0) * x.r); nb = np.bincount(di, (x.s < 0).astype(float)); I = rng.integers(0, len(ud), (500, len(ud)))
        bs = pa[I].sum(1) / np.maximum(na[I].sum(1), 1) - pb[I].sum(1) / np.maximum(nb[I].sum(1), 1)
        return float(a.r.mean() - b.r.mean()), (round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3))
    pd.set_option("display.width", 250)
    for uni in ("liquid500", "all"):
        res = {}
        for cp in (10, 20):
            U = S[(S.zage == cp) & (S.l500 if uni == "liquid500" else True)].copy()
            R = {"n_zones": int(len(U))}
            rows = []
            for oc in OUTC:
                U["r"] = U[oc] - U.groupby("cell")[oc].transform("mean"); sc = 100 if oc == "up" else 1
                lad = U.groupby("cq").agg(raw=(oc, "mean"), resid=("r", "mean"), n=("r", "count"))
                diff, ci = boot_diff(U[U.cq == 1][["d", "r"]], U[U.cq == 5][["d", "r"]])
                yr = (U[U.cq == 1].groupby("yr").r.mean() - U[U.cq == 5].groupby("yr").r.mean()).dropna()
                mono = bool(np.all(np.diff(lad.resid.to_numpy()) <= 0) or np.all(np.diff(lad.resid.to_numpy()) >= 0))
                rows.append({"outcome": oc, "ladder_raw q1..q5": [round(v * sc, 2) for v in lad.raw], "ladder_resid q1..q5": [round(v * sc, 2) for v in lad.resid],
                             "q1-q5": None if diff is None else round(diff * sc, 2), "ci": None if ci is None else [round(ci[0] * sc, 2), round(ci[1] * sc, 2)],
                             "yrs_q1>q5": f"{int((yr > 0).sum())}/{len(yr)}", "monotone": mono, "n": int(U[oc].notna().sum())})
            T = pd.DataFrame(rows); R["ladder"] = T.to_dict("records")
            sub = []
            for nm, m in (("q1 & EMA89 in box", (U.cq == 1) & U.e89in), ("q1 & EMA89 out of box", (U.cq == 1) & ~U.e89in),
                          ("q1 & EMA34>EMA89", (U.cq == 1) & U.e34up), ("q1 & EMA34<EMA89", (U.cq == 1) & ~U.e34up),
                          ("q1 ACC", (U.cq == 1) & (U.ztype == "ACC")), ("q1 REACC", (U.cq == 1) & (U.ztype == "REACC")), ("q1 OTHER", (U.cq == 1) & (U.ztype == "OTHER"))):
                d_ = {"group": nm, "n": int(m.sum())}
                for oc in OUTC:
                    r_ = (U[oc] - U.groupby("cell")[oc].transform("mean"))[m]
                    d_[oc] = round(float(r_.mean()) * (100 if oc == "up" else 1), 2) if r_.notna().sum() >= 30 else None
                sub.append(d_)
            R["subgroups_resid"] = sub; res[f"cp{cp}"] = R
            print(f"\n===== {uni} · checkpoint Z0+{cp} · zones {len(U):,}"); print(T.to_string(index=False)); print(pd.DataFrame(sub).to_string(index=False))
        fa = res["cp10"]["ladder"]; get = lambda o: abs(next(r for r in fa if r["outcome"] == o)["q1-q5"] or 0)
        if uni == "liquid500":
            out["first_test"]["b_STOP"] = bool(get("up") < 1.5 and get("exit_run") < 0.25 and get("M") < 0.19)
        out["tables"][uni] = res
    out["first_test"]["a_STOP"] = bool(max(v for k, v in out["first_test"].items() if k.startswith("a_")) >= 0.80)
    log("first test", out["first_test"])
    json.dump(out, open(f"{H}/ZONE_EMA_COIL_MINE.json", "w"), indent=1, default=str, ensure_ascii=False)


if __name__ == "__main__":
    main()
