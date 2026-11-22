"""L34_CONT_ZONE_V1 — sealed test (spec.json / SPEC.md).
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/l34_cont_zone_v1/test.py <seal16>"""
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
    M = bk.market_excess(); c = bk.c; av = bk.B["avg_vol_20d"].to_numpy(float)
    starts = np.asarray(bk.starts, np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); pos = idx - starts[sid]
    first = np.zeros(n, bool); first[starts] = True
    S = pd.read_parquet(STORE, columns=["sym", "d", "lsig", "tz", "zone", "zpos", "ztype"], filters=[("d", "<=", WIN["HOLDOUT"][1])])
    j = bk.rows_of("sym", S.sym.to_numpy(), S.d.to_numpy()); k_ = j >= 0; j = j[k_]
    LS = np.full(n, None, object); TZ = np.full(n, None, object); ZN = np.full(n, -1, np.int64); ZP = np.full(n, np.nan); ZT = np.full(n, None, object)
    LS[j] = S.lsig.astype(object).to_numpy()[k_]; TZ[j] = S.tz.astype(object).to_numpy()[k_]; ZN[j] = S.zone.to_numpy()[k_]
    ZP[j] = S.zpos.to_numpy()[k_]; ZT[j] = S.ztype.astype(object).to_numpy()[k_]; del S
    L34 = LS == "L34"; tzs = pd.Series(TZ).fillna("")
    EVENT = L34 & tzs.isin(["T1", "T1G"]).to_numpy() & np.r_[False, L34[:-1]] & np.r_[False, tzs.str.startswith("Z").to_numpy()[:-1]] & ~first
    IN = EVENT & (ZN >= 0); OUT = EVENT & (ZN < 0)
    c60 = np.r_[np.full(60, np.nan), c[:-60]].astype(float); c60[pos < 60] = np.nan; RET60 = c / c60 - 1
    EL = bk.ok & np.isfinite(M) & (pos >= 200) & np.isfinite(RET60); ix = np.flatnonzero(EL)
    rq = np.full(n, -1); rq[ix] = np.minimum((pd.Series(RET60[ix]).groupby(D[ix]).rank(pct=True).to_numpy() * 5).astype(int), 4)
    dayi = np.full(n, -1, np.int64); dayi[ix] = np.unique(D[ix], return_inverse=True)[1]
    CELL = np.full(n, -1, np.int64); CELL[ix] = ((dayi[ix] * 3 + bk.band[ix]) * 5 + bk.aq(ix)) * 5 + rq[ix]
    L500 = (pd.Series(c * av).where(bk.ok).groupby(D).rank(ascending=False).to_numpy() <= 500)
    W = {w: bk.in_window(idx, a, b) & EL for w, (a, b) in WIN.items()}
    res = {"spec": f"seal {SEAL}", "counts": {w: {"IN": int((IN & W[w]).sum()), "OUT": int((OUT & W[w]).sum())} for w in WIN}, "tests": {}, "descriptive": {}}
    log("counts", res["counts"])

    def save():
        json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
    nv = res["counts"]["VERIFY"]["IN"]; stop_a = nv < SPEC["first_test_min_n"]
    res["first_test"] = {"a_VERIFY_IN_n": nv, "STOP_a": bool(stop_a)}; save()

    def xs(evmask, U, w):
        ctrl = EL & U & ~EVENT; cm = pd.Series(M[ctrl]).groupby(CELL[ctrl]).mean()
        e = np.flatnonzero(evmask & W[w] & U); mu = cm.reindex(CELL[e]).to_numpy(); kk = np.isfinite(mu)
        return e[kk], M[e[kk]] - mu[kk], int((~kk).sum())

    def stats(e, x, drop):
        if len(x) < 20:
            return {"n": int(len(x))}
        dd = D[e]; yd = pd.Series(x).groupby(dd.astype("U4")).mean(); o_ = np.argsort(-M[e]); dm = pd.Series(x).groupby(dd).mean()
        return {"mean": r3(x.mean()), "median": r3(np.median(x)), "n": int(len(x)), "dropped_no_cell": drop, "days": int(len(np.unique(dd))),
                "tickers": int(len(np.unique(tk[e]))), "block_bound": r3(block_bound(x, dd, ALPHA, SIDE)), "day_bound": r3(day_bound(x, dd, ALPHA, SIDE)),
                "drop_top3": r3(x[o_[3:]].mean()), "years_pos": f"{int((yd > 0).sum())}/{len(yd)}", "years": yd.round(3).to_dict(), "day_mean": r3(dm.mean()),
                "minus_50bp": r3(x.mean() - 0.5), "raw60_mean": r3(np.nanmean(bk.R2[e])), "raw60_median": r3(np.nanmedian(bk.R2[e]))}

    def h1(evmask, U=None):
        U = np.ones(n, bool) if U is None else U
        return {w: stats(*xs(evmask, U, w)) for w in WIN}

    def h2(U=None):
        U = np.ones(n, bool) if U is None else U; T = {}
        for w in WIN:
            ei, xi, _ = xs(IN, U, w); eo, xo, _ = xs(OUT, U, w)
            if len(xi) < 20 or len(xo) < 20:
                T[w] = {"n_in": int(len(xi)), "n_out": int(len(xo))}; continue
            N = len(xi) + len(xo); y = np.r_[xi * N / len(xi), -xo * N / len(xo)]; dd = np.r_[D[ei], D[eo]]
            T[w] = {"diff": r3(xi.mean() - xo.mean()), "in_mean": r3(xi.mean()), "out_mean": r3(xo.mean()), "in_median": r3(np.median(xi)), "out_median": r3(np.median(xo)),
                    "n_in": int(len(xi)), "n_out": int(len(xo)), "block_bound": r3(block_bound(y, dd, ALPHA, SIDE)), "day_bound": r3(day_bound(y, dd, ALPHA, SIDE))}
        return T
    brief = lambda T: {w: {kk: T[w].get(kk) for kk in ("mean", "median", "n", "days", "tickers", "block_bound", "day_bound", "drop_top3", "years_pos", "day_mean")} for w in WIN}
    T1 = h1(IN); v1 = T1["VERIFY"].get("mean"); stop_b = v1 is None or v1 < SPEC["first_test_threshold"]
    res["first_test"].update({"b_VERIFY_H1": v1, "STOP_b": bool(stop_b)}); stop = stop_a or stop_b
    if stop:
        T1["verdict"] = "NULL (first-test STOP: underpowered)" if stop_a else "NULL (first-test STOP)"
    else:
        V = T1["VERIFY"]
        sup = (V["mean"] >= 0.5 and V["block_bound"] > 0 and V["median"] > 0 and V["drop_top3"] > 0 and int(V["years_pos"].split("/")[0]) >= 6
               and V["days"] >= 200 and V["tickers"] >= 100)
        T1["verdict"] = "SUPPORTED" if sup else "WEAK" if V["mean"] >= 0.19 and V["day_bound"] > 0 else "NULL"
    res["tests"]["H1"] = T1; save(); log("H1", T1["verdict"], brief(T1))
    if stop:
        res["tests"]["H2"] = {"verdict": "NULL (first-test STOP — not read)"}
    else:
        T2 = h2(); V = T2["VERIFY"]
        sup = V.get("diff") is not None and V["diff"] >= 0.5 and V["block_bound"] > 0 and V["in_median"] > V["out_median"]
        T2["verdict"] = "SUPPORTED" if sup else "WEAK" if (V.get("diff") or -9) >= 0.19 and V["day_bound"] > 0 else "NULL"
        res["tests"]["H2"] = T2; log("H2", T2["verdict"], T2)
    save()
    DS = res["descriptive"]
    DS["OUT_vs_all_bars"] = brief(h1(OUT)); DS["liquid500_H1"] = brief(h1(IN, L500)); DS["liquid500_H2"] = h2(L500)
    for b, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
        DS[f"H1_band_{bn}"] = brief(h1(IN & (bk.band == b))); DS[f"H2_band_{bn}"] = h2(bk.band == b) if b == 1 else None
    for lo_, hi_, nm in ((-9, 1 / 3, "low"), (1 / 3, 2 / 3, "mid"), (2 / 3, 9, "high")):
        DS[f"H1_box_pos_{nm}"] = brief(h1(IN & (ZP >= lo_) & (ZP < hi_)))
    for t_ in ("ACC", "REACC", "OTHER"):
        DS[f"H1_ztype_{t_}"] = brief(h1(IN & (ZT == t_)))
    for kk, vv in DS.items():
        log(kk, vv)
    save(); log("done", {hh: t["verdict"] for hh, t in res["tests"].items()})


if __name__ == "__main__":
    main()
