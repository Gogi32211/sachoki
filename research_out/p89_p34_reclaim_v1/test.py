"""P89_P34_RECLAIM_V1 — sealed test (spec.json / SPEC.md).
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/p89_p34_reclaim_v1/test.py <seal16>"""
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
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"; STORE = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet"


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1], hist=LAKE); n = bk.n; D = bk.D; idx = np.arange(n); tk = np.asarray(bk.tk)
    M = bk.market_excess(); c = bk.c; o = bk.o; lo = bk.l; av = bk.B["avg_vol_20d"].to_numpy(float)
    starts = np.asarray(bk.starts, np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); st_of = starts[sid]; pos = idx - st_of
    e34 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=34, adjust=False).mean()).to_numpy()
    e89 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=89, adjust=False).mean()).to_numpy()
    P34 = (o < e34) & (c > e34); P89 = (o < e89) & (c > e89)
    # contract: agreement with the nightly store
    S = pd.read_parquet(STORE, columns=["sym", "d", "p34", "p89", "zone"]); j = bk.rows_of("sym", S.sym.to_numpy(), S.d.to_numpy()); k_ = j >= 0
    agree = float(((P34[j[k_]] == S.p34.to_numpy()[k_]) & (P89[j[k_]] == S.p89.to_numpy()[k_])).mean()); ZONE = np.zeros(n, bool); ZONE[j[k_]] = S.zone.to_numpy()[k_] >= 0
    del S; log("store agreement", round(agree, 6)); assert agree >= 0.999, "store / test P-cross disagreement"

    def last_before(flag):
        p = np.where(flag, idx, -1).astype(float); p[p < 0] = np.nan
        lp = pd.Series(p).groupby(sid).ffill().to_numpy(); lp = np.r_[np.nan, lp[:-1]]; lp[starts] = np.nan
        return lp                                                       # last index strictly before t (nan = none)
    lp89 = last_before(P89); lp34 = last_before(P34); age89 = idx - lp89
    EVENT = P34 & ~P89 & (age89 >= 1) & (age89 <= 10) & ~(lp34 >= lp89)
    CTRL2 = P34 & ~P89 & ~((age89 >= 1) & (age89 <= 10))
    c60 = np.r_[np.full(60, np.nan), c[:-60]].astype(float); c60[pos < 60] = np.nan; RET60 = c / c60 - 1
    EL = bk.ok & np.isfinite(M) & (pos >= 200) & np.isfinite(RET60); ix = np.flatnonzero(EL)
    rq = np.full(n, -1); rq[ix] = np.minimum((pd.Series(RET60[ix]).groupby(D[ix]).rank(pct=True).to_numpy() * 5).astype(int), 4)
    dayi = np.full(n, -1, np.int64); dayi[ix] = np.unique(D[ix], return_inverse=True)[1]
    CELL = np.full(n, -1, np.int64); CELL[ix] = ((dayi[ix] * 3 + bk.band[ix]) * 5 + bk.aq(ix)) * 5 + rq[ix]
    dv = c * av; L500 = (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False).to_numpy() <= 500)
    W = {w: bk.in_window(idx, a, b) & EL for w, (a, b) in WIN.items()}
    # first test (a): overlap with EMA34_89_V1 H2 / H3 first bars
    up = e34 > e89; Z = up & (c > e89) & (c < e34); R = up & (lo < e89) & (c > e89)
    lagf = lambda x: np.r_[False, x[:-1]] & (pos >= 1)
    H23 = (Z & ~lagf(Z)) | (R & ~lagf(R))
    ev_v = np.flatnonzero(EVENT & W["VERIFY"] & L500); ov = float(H23[ev_v].mean()) if len(ev_v) else np.nan
    res = {"spec": f"seal {SEAL}", "store_agreement": r3(agree), "first_test": {"a_overlap_H2H3": r3(ov), "a_n": int(len(ev_v)), "STOP_a": bool(ov >= SPEC["first_test_overlap"])},
           "tests": {}, "descriptive": {}}

    def save():
        json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
    save(); log("first test (a)", res["first_test"])

    def contrast(evmask, ctrlmask, uni, extra=None):
        U = L500 if uni == "l500" else np.ones(n, bool)
        ctrl = EL & U & ctrlmask; cm = pd.Series(M[ctrl]).groupby(CELL[ctrl]).mean()
        T = {}
        for w in WIN:
            e = np.flatnonzero(evmask & W[w] & U & (extra if extra is not None else True))
            mu = cm.reindex(CELL[e]).to_numpy(); kk = np.isfinite(mu); e = e[kk]; x = M[e] - mu[kk]
            if len(x) < 20:
                T[w] = {"n": int(len(x))}; continue
            dd = D[e]; yd = pd.Series(x).groupby(dd.astype("U4")).mean(); o_ = np.argsort(-M[e]); dm = pd.Series(x).groupby(dd).mean()
            top20 = pd.Series(M[e]).groupby(tk[e]).size().sort_values(ascending=False).index[:20]; keep = ~np.isin(tk[e], top20)
            T[w] = {"mean": r3(x.mean()), "median": r3(np.median(x)), "n": int(len(x)), "dropped_no_cell": int((~kk).sum()), "days": int(len(np.unique(dd))),
                    "tickers": int(len(np.unique(tk[e]))), "block_bound": r3(block_bound(x, dd, ALPHA, SIDE)), "day_bound": r3(day_bound(x, dd, ALPHA, SIDE)),
                    "drop_top3": r3(x[o_[3:]].mean()), "years_pos": f"{int((yd > 0).sum())}/{len(yd)}", "years": yd.round(3).to_dict(),
                    "day_mean": r3(dm.mean()), "top20_removed": r3(x[keep].mean()), "minus_50bp": r3(x.mean() - 0.5),
                    "raw60_mean": r3(np.nanmean(bk.R2[e])), "raw60_median": r3(np.nanmedian(bk.R2[e]))}
        return T

    def verdict(T):
        V = T["VERIFY"]
        if V.get("mean") is None:
            return "NULL (too few)"
        sup = (V["mean"] >= 0.5 and V["block_bound"] > 0 and V["median"] > 0 and V["drop_top3"] > 0 and int(V["years_pos"].split("/")[0]) >= 6
               and V["days"] >= 200 and V["tickers"] >= 100)
        return "SUPPORTED" if sup else "WEAK" if V["mean"] >= 0.19 and V["day_bound"] > 0 else "NULL"
    brief = lambda T: {w: {kk: T[w].get(kk) for kk in ("mean", "median", "n", "days", "tickers", "block_bound", "day_bound", "drop_top3", "years_pos", "day_mean", "top20_removed")} for w in WIN}
    T1 = contrast(EVENT, ~EVENT, "l500"); v1 = T1["VERIFY"].get("mean"); dv1 = T1["VERIFY"].get("days", 0)
    stop_b = v1 is None or v1 < SPEC["first_test_threshold"] or dv1 < SPEC["first_test_min_days"]
    res["first_test"].update({"b_VERIFY_H1": v1, "b_days": dv1, "STOP_b": bool(stop_b)}); stop = res["first_test"]["STOP_a"] or stop_b
    T1["verdict"] = ("NULL (first-test STOP: redundant with EMA34_89 H2/H3)" if res["first_test"]["STOP_a"] else "NULL (first-test STOP)") if stop else verdict(T1)
    res["tests"]["H1"] = T1; save(); log("H1", T1["verdict"], brief(T1))
    if stop:
        res["tests"]["H2"] = {"verdict": "NULL (first-test STOP — not read)"}
    else:
        T2 = contrast(EVENT, CTRL2, "l500"); T2["verdict"] = verdict(T2); res["tests"]["H2"] = T2; log("H2", T2["verdict"], brief(T2))
    save()
    DS = res["descriptive"]
    DS["H1_full_universe"] = brief(contrast(EVENT, ~EVENT, "all")); DS["H2_full_universe"] = brief(contrast(EVENT, CTRL2, "all"))
    for b, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
        DS[f"H1_l500_band_{bn}"] = brief(contrast(EVENT, ~EVENT, "l500", bk.band == b))
    DS["H1_l500_p89age_1-3"] = brief(contrast(EVENT, ~EVENT, "l500", (age89 >= 1) & (age89 <= 3)))
    DS["H1_l500_p89age_4-10"] = brief(contrast(EVENT, ~EVENT, "l500", (age89 >= 4) & (age89 <= 10)))
    DS["H1_l500_in_zone"] = brief(contrast(EVENT, ~EVENT, "l500", ZONE)); DS["H1_l500_out_of_zone"] = brief(contrast(EVENT, ~EVENT, "l500", ~ZONE))
    DS["H1_l500_not_H2H3_first_bar"] = brief(contrast(EVENT, ~EVENT, "l500", ~H23))
    for kk, vv in DS.items():
        log(kk, vv)
    save(); log("done", {hh: t["verdict"] for hh, t in res["tests"].items()})


if __name__ == "__main__":
    main()
