"""REACC_TIGHT_V1 — sealed test (spec.json / SPEC.md). Entry + cell definitions copied from research_out/zone_reacc/describe.py.
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/reacc_tight_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]; SIDE = +1
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"; ST = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross"; CUT = SPEC["narrow_cut"]


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1], hist=LAKE); n = bk.n; D = bk.D; idx = np.arange(n); c = bk.c; h = bk.h; l = bk.l
    av = bk.B["avg_vol_20d"].to_numpy(float); tk = np.asarray(bk.tk); eos = bk.ends_of
    starts = np.asarray(bk.starts); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); pos = idx - starts[sid]
    c120 = np.r_[np.full(120, np.nan), c[:-120]]; c120[pos < 120] = np.nan; R120 = c / c120 - 1
    okr = bk.ok & np.isfinite(R120); rq = np.full(n, -1); rq[okr] = np.minimum((pd.Series(R120[okr]).groupby(D[okr]).rank(pct=True).to_numpy() * 5).astype(int), 4)
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[bk.ok]):
        g_ = np.flatnonzero(bk.ok & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band); L500 = (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False).to_numpy() <= 500)
    Z = pd.read_parquet(f"{ST}/zones.parquet"); Z["z0"] = bk.rows_of("ticker", Z.tk.to_numpy(), Z.z0_d.to_numpy()); Z = Z[Z.z0 >= 0].copy()
    Z["zb"] = bk.rows_of("ticker", Z.tk.to_numpy(), Z.zb_d.astype(object).fillna("0000").astype(str).to_numpy()); z0 = Z.z0.to_numpy()
    Z["bwp"] = (Z.zhi - Z.zlo) / c[z0]
    Z["bw_t"] = Z.groupby(yrs[z0]).bwp.transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=False)).to_numpy()
    rows = []
    for zr in Z.itertuples():
        if zr.zl == 1 and zr.zb >= 0:
            b = zr.zb; rows.append(("E1", zr.Index, b))
            for r in range(b + 1, min(b + 11, eos[b])):
                if l[r] <= zr.zhi and c[r] > zr.zhi:
                    rows.append(("E3", zr.Index, r)); break
    E = pd.DataFrame(rows, columns=["entry", "zi", "j"]).join(Z[["ztype", "bwp", "bw_t"]], on="zi"); j = E.j.to_numpy()
    E = E[bk.ok[j]].copy(); j = E.j.to_numpy()
    E["d"] = D[j]; E["yr"] = yrs[j]; E["tkr"] = tk[j]; E["l500"] = L500[j]; E["band"] = band[j]
    E["cell"] = E.entry + "_" + E.yr + "_" + pd.Series(dvq[j]).astype(str).to_numpy() + "_" + pd.Series(aq[j]).astype(str).to_numpy() + "_" + E.band.astype(str) + "_" + E.bw_t.astype(str) + "_q" + pd.Series(rq[j]).astype(str).to_numpy()
    E["ARM"] = (E.ztype == "REACC") & (E.bwp <= CUT)
    Wm = {w: bk.in_window(j, a, b) for w, (a, b) in WIN.items()}
    cnt = {w: {en: int((E.ARM & (E.entry == en) & E.l500 & Wm[w]).sum()) for en in ("E1", "E3")} for w in WIN}
    res = {"spec": f"seal {SEAL}", "counts_l500": cnt, "first_test": {}, "tests": {}, "descriptive": {}}
    stop_a = cnt["VERIFY"]["E1"] < SPEC["first_test_min_n"]["H1"] or cnt["VERIFY"]["E3"] < SPEC["first_test_min_n"]["H2"]
    res["first_test"]["STOP_a"] = bool(stop_a); log("counts", cnt)
    def save():
        json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
    save()
    M = bk.market_excess(); E["M"] = M[j]; E["raw"] = bk.R2[j]
    mine_re = E[(E.ztype == "REACC") & Wm["MINE"]]; wide_cut = float(mine_re.groupby("yr").bwp.quantile(2 / 3).median())
    res["descriptive"]["REACC_wide_cut_from_MINE"] = round(wide_cut, 4)

    def block(armmask, entry, uni):
        U = E[(E.entry == entry) & (E.l500 if uni == "l500" else True)]
        T = {}
        for w in WIN:
            V = U[Wm[w][U.index.map(lambda i: True) if False else np.ones(len(U), bool)] if False else U]
            V = U[bk.in_window(U.j.to_numpy(), *WIN[w])]; V = V[np.isfinite(V.M)]
            x = (V.M - V.groupby("cell").M.transform("mean"))[armmask.reindex(V.index).fillna(False).to_numpy()]
            X = V.loc[x.index]
            if len(x) < 20:
                T[w] = {"n": int(len(x))}; continue
            xx = x.to_numpy(); dd = X.d.to_numpy(); yd = pd.Series(xx).groupby(X.yr.to_numpy()).mean(); o_ = np.argsort(-X.M.to_numpy())
            top20 = X.tkr.value_counts().index[:20]; keep = ~X.tkr.isin(top20).to_numpy()
            T[w] = {"mean": r3(xx.mean()), "median": r3(np.median(xx)), "n": int(len(xx)), "days": int(len(np.unique(dd))), "tickers": int(X.tkr.nunique()),
                    "block_bound": r3(block_bound(xx, dd, ALPHA, SIDE)), "day_bound": r3(day_bound(xx, dd, ALPHA, SIDE)), "drop_top3": r3(xx[o_[3:]].mean()),
                    "years_pos": f"{int((yd > 0).sum())}/{len(yd)}", "years": yd.round(3).to_dict(), "day_mean": r3(pd.Series(xx).groupby(dd).mean().mean()),
                    "top20_removed": r3(xx[keep].mean()), "minus_50bp": r3(xx.mean() - 0.5), "raw60_mean": r3(X.raw.mean()), "raw60_median": r3(X.raw.median())}
        return T

    def verdict(T):
        V = T["VERIFY"]
        if V.get("mean") is None:
            return "NULL (too few)"
        sup = (V["mean"] >= 0.5 and V["block_bound"] > 0 and V["median"] > 0 and V["drop_top3"] > 0 and int(V["years_pos"].split("/")[0]) >= 6
               and V["days"] >= 200 and V["tickers"] >= 100)
        return "SUPPORTED" if sup else "WEAK" if V["mean"] >= 0.19 and V["day_bound"] > 0 else "NULL"
    brief = lambda T: {w: {k: T[w].get(k) for k in ("mean", "median", "n", "days", "tickers", "block_bound", "day_bound", "drop_top3", "years_pos", "top20_removed")} for w in WIN}
    T1 = block(E.ARM, "E1", "l500"); v1 = T1["VERIFY"].get("mean"); stop_b = v1 is None or v1 < SPEC["first_test_threshold"]
    res["first_test"].update({"b_VERIFY_H1": v1, "STOP_b": bool(stop_b)}); stop = stop_a or stop_b
    T1["verdict"] = ("NULL (first-test STOP: power)" if stop_a else "NULL (first-test STOP)") if stop else verdict(T1)
    res["tests"]["H1"] = T1; save(); log("H1", T1["verdict"], brief(T1))
    if stop:
        res["tests"]["H2"] = {"verdict": "NULL (first-test STOP — not read)"}
    else:
        T2 = block(E.ARM, "E3", "l500"); T2["verdict"] = verdict(T2); res["tests"]["H2"] = T2; log("H2", T2["verdict"], brief(T2))
    save()
    DS = res["descriptive"]; RE = E.ztype == "REACC"
    for en in ("E1", "E3"):
        DS[f"{en}_full_universe"] = brief(block(E.ARM, en, "all"))
        DS[f"{en}_REACC_mid"] = brief(block(RE & (E.bwp > CUT) & (E.bwp <= wide_cut), en, "l500"))
        DS[f"{en}_REACC_wide"] = brief(block(RE & (E.bwp > wide_cut), en, "l500"))
        DS[f"{en}_OTHER_narrow"] = brief(block((E.ztype == "OTHER") & (E.bwp <= CUT), en, "l500"))
        DS[f"{en}_ACC_narrow"] = brief(block((E.ztype == "ACC") & (E.bwp <= CUT), en, "l500"))
        for b_, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
            DS[f"{en}_band_{bn}"] = brief(block(E.ARM & (E.band == b_), en, "l500"))
    for kk, vv in DS.items():
        log(kk, vv)
    save(); log("done", {hh: t["verdict"] for hh, t in res["tests"].items()})


if __name__ == "__main__":
    main()
