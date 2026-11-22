"""GC_ZONE_UP_V1 — sealed test (spec.json / SPEC.md).
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/gc_zone_up_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/zone_1m_anatomy")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402
from spring_zone import zones_v2  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; FTN = SPEC["first_test_min_n"]; SIDE = +1


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    bk = Book21(first="2003-09-10", last=WIN["HOLDOUT"][1]); n = bk.n; c = bk.c; h = bk.h; l = bk.l; D = bk.D; idx = np.arange(n)
    M = bk.market_excess(); sym = bk.B["sym"].to_numpy(); av = bk.B["avg_vol_20d"].to_numpy(float)
    EL = bk.ok & np.isfinite(M) & (sym != "AMD"); atr = bk.atrp; tk = bk.tk
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos_in = idx - starts[sid]
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, atr, starts, ends)
    ZB, ZL = np.asarray(ZB), np.asarray(ZL)
    g = pd.Series(c).groupby(sid)
    e50 = g.transform(lambda x: x.ewm(span=50, adjust=False).mean()).to_numpy(); e200 = g.transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
    p50 = np.r_[np.nan, e50[:-1]]; p200 = np.r_[np.nan, e200[:-1]]; first_row = pos_in == 0
    GC = (e50 > e200) & (p50 <= p200) & ~first_row & (pos_in >= 400)
    upx = np.zeros(n, bool); upx[ZB[(ZL == 1) & (ZB >= 0)]] = True
    last = np.where(upx, idx, -1).astype(float); last[last < 0] = np.nan
    last = pd.Series(last).groupby(sid).ffill().to_numpy()
    since = idx - last  # NaN = no UP exit yet in this series (ffill is per series)
    ARM = GC & (since >= 0) & (since <= 25)
    log("rows", n, "GC", int((GC & EL).sum()), "ARM", int((ARM & EL).sum()), "UP exits", int(upx.sum()))
    W = {w: bk.in_window(idx, a, b) for w, (a, b) in WIN.items()}; ANYW = W["MINE"] | W["VERIFY"] | W["HOLDOUT"]
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[EL]):
        g_ = np.flatnonzero(EL & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band)
    sb = np.full(n, -1); ok_s = np.isfinite(since) & (since >= 0)
    sb[ok_s] = np.minimum(since[ok_s] // 5 - (since[ok_s] % 5 == 0) * (since[ok_s] > 0), 4).astype(int)  # 0-5,6-10,11-15,16-20,21-25
    rk = pd.Series(dv).where(EL).groupby(D).rank(ascending=False).to_numpy(); L500 = rk <= 500

    def frame(mask, with_sb=False):
        j = np.flatnonzero(mask & EL & ANYW)
        cell = pd.Series(yrs[j]) + "_" + pd.Series(dvq[j]).astype(str) + "_" + pd.Series(aq[j]).astype(str) + "_" + pd.Series(band[j]).astype(str)
        if with_sb:
            cell = cell + "_" + pd.Series(sb[j]).astype(str)
        return pd.DataFrame({"j": j, "tk": tk[j], "d": D[j], "M": M[j], "raw60": bk.R2[j], "cell": cell.to_numpy()})

    res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}

    def save():
        json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)

    def contrast(X, Y):
        cm = Y.groupby("cell").M.mean(); ref = X.cell.map(cm); k_ = ref.notna().to_numpy(); X = X[k_]; x = (X.M - ref[k_]).to_numpy()
        T = {"n_arm": int(len(k_)), "dropped_no_cell": int((~k_).sum()), "n_base": int(len(Y))}
        for w in WIN:
            m = W[w][X.j.to_numpy()]
            if m.sum() < 5:
                T[w] = {"n": int(m.sum())}; continue
            xx = x[m]; dd = X.d.to_numpy()[m]; Mw = X.M.to_numpy()[m]; yd = pd.Series(xx).groupby(dd.astype("U4")).mean(); o_ = np.argsort(-Mw)
            T[w] = {"mean": r3(xx.mean()), "median": r3(np.median(xx)), "n": int(m.sum()), "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(X.tk.to_numpy()[m]))),
                    "block_bound": r3(block_bound(xx, dd, ALPHA, SIDE)) if m.sum() >= 20 else None, "day_bound": r3(day_bound(xx, dd, ALPHA, SIDE)) if m.sum() >= 20 else None,
                    "drop_top3": r3(xx[o_[3:]].mean()) if m.sum() > 3 else None, "drop_top5": r3(xx[o_[5:]].mean()) if m.sum() > 5 else None,
                    "years_pos": f"{int((yd > 0).sum())}/{len(yd)}", "years": yd.round(3).to_dict(),
                    "M_mean": r3(Mw.mean()), "raw60_mean": r3(np.nanmean(X.raw60.to_numpy()[m])), "raw60_median": r3(np.nanmedian(X.raw60.to_numpy()[m])),
                    "P_raw60_ge30": r3((X.raw60.to_numpy()[m] >= 30).mean() * 100)}
        return T

    def verdict(T):
        V = T["VERIFY"]
        if V.get("mean") is None or V.get("block_bound") is None:
            return "NULL (too few)"
        sup = (V["mean"] >= 0.5 and V["block_bound"] > 0 and V["median"] > 0 and (V["drop_top3"] or -1) > 0 and int(V["years_pos"].split("/")[0]) >= 6
               and V["days"] >= 60 and V["tickers"] >= 50)
        return "SUPPORTED" if sup else "WEAK" if V["mean"] >= 0.19 and V["day_bound"] > 0 else "NULL"

    KS = ("mean", "median", "n", "days", "tickers", "block_bound", "day_bound", "drop_top3", "years_pos", "M_mean", "raw60_mean")
    A1 = frame(ARM); B1 = frame(GC & ~ARM)
    T1 = contrast(A1, B1); v1 = T1["VERIFY"].get("mean"); nv = T1["VERIFY"].get("n", 0); stop = v1 is None or v1 < FT or nv < FTN
    T1["first_test"] = {"VERIFY_H1_mean": v1, "VERIFY_n": nv, "STOP": bool(stop)}; T1["verdict"] = "NULL (first-test STOP)" if stop else verdict(T1)
    res["tests"]["H1"] = T1; save(); log("H1", T1["verdict"], {w: {k: T1[w].get(k) for k in KS} for w in WIN})
    A2 = frame(ARM, True); B2 = frame((since >= 0) & (since <= 25) & ~GC, True)
    if stop:
        res["tests"]["H2"] = {"verdict": "NULL (first-test STOP — not read)"}; T2d = contrast(A2, B2); res["descriptive"]["H2_after_stop"] = {w: {k: T2d[w].get(k) for k in KS} for w in WIN}
    else:
        T2 = contrast(A2, B2); T2["verdict"] = verdict(T2); res["tests"]["H2"] = T2
        log("H2", T2["verdict"], {w: {k: T2[w].get(k) for k in KS} for w in WIN})
    save(); DS = res["descriptive"]

    def brief(T):
        return {w: {k: T[w].get(k) for k in KS + ("P_raw60_ge30",)} for w in WIN}
    for b, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
        DS[f"H1_band_{bn}"] = brief(contrast(A1[band[A1.j] == b], B1))
    DS["H1_liquid500"] = brief(contrast(A1[L500[A1.j]], B1[L500[B1.j]]))
    for lo_, hi_ in ((0, 10), (11, 25), (26, 50), (51, 120)):
        DS[f"GC_since_{lo_}_{hi_}_vs_otherGC"] = brief(contrast(frame(GC & (since >= lo_) & (since <= hi_)), frame(GC & ~((since >= lo_) & (since <= hi_)))))
    allb = frame(np.ones(n, bool)); DS["allGC_vs_all_bars"] = brief(contrast(frame(GC), allb))
    for k, v in DS.items():
        log(k, v)
    save(); log("done", {hh: t["verdict"] for hh, t in res["tests"].items()})


if __name__ == "__main__":
    main()
