"""CHAIN_SUB21_V1 — sealed test (spec.json / SPEC.md). Definitions copied verbatim from research_out/zone_1m_anatomy/sequence.py.
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/chain_sub21_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/zone_1m_anatomy")
import numpy as np, pandas as pd  # noqa: E401
from multiprocessing import Pool  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402
from spring_zone import zones_v2, m1_sig  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; FTN = SPEC["first_test_min_n"]; SIDE = +1


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1]); n = bk.n; c = bk.c; h = bk.h; l = bk.l; o = bk.o; D = bk.D; idx = np.arange(n)
    M = bk.market_excess(); EL = bk.ok & np.isfinite(M); sym = bk.B["sym"].to_numpy(); av = bk.B["avg_vol_20d"].to_numpy(float); vol = bk.B["volume"].to_numpy(float)
    atr = bk.atrp; tk = bk.tk
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos_in = idx - starts[sid]
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, atr, starts, ends)
    Z0, ZB, ZL, ZHI = (np.asarray(x) for x in (Z0, ZB, ZL, ZHI))
    p20 = pd.Series(l).groupby(sid).transform(lambda x: x.shift(1).rolling(20, min_periods=20).min()).to_numpy()
    und = (l < p20) & (pos_in >= 21); rec_day = np.full(n, -1)
    for u in np.flatnonzero(und):
        for r in range(u, min(u + 4, ends[sid[u]])):
            if c[r] > p20[u]:
                if rec_day[r] < 0:
                    rec_day[r] = u
                break
    REC = rec_day >= 0
    e89 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=89, adjust=False).mean()).to_numpy()
    avp = np.r_[np.nan, av[:-1]]; avp[starts] = np.nan
    cpos = (c - l) / np.where(h > l, h - l, np.nan)
    P89 = (o < e89) & (c > e89) & (pos_in >= 178)
    GP89 = P89 & (vol >= 1.3 * avp) & (cpos >= 2 / 3)
    W = {w: bk.in_window(idx, a, b) for w, (a, b) in WIN.items()}; ANYW = W["MINE"] | W["VERIFY"] | W["HOLDOUT"]
    up = np.flatnonzero(ZL == 1); bkr = ZB[up]; keep = EL[bkr] & ANYW[bkr]; up = up[keep]; bkr = bkr[keep]
    mg = atr[bkr] * c[bkr]
    good = (vol[bkr] >= 1.5 * avp[bkr]) & (cpos[bkr] >= 2 / 3) & (c[bkr] <= ZHI[up] + 2 * mg)
    up = up[good]; bkr = bkr[good]; log("good UP breakouts in windows", len(up))
    recs = np.flatnonzero(REC & (zid >= 0)); recs = recs[np.isin(zid[recs], up)]
    tasks = {}
    for u in np.unique(rec_day[recs]):
        tasks.setdefault(sym[u], []).append(D[u])
    log("1m tasks", len(tasks), "symbols", sum(len(v) for v in tasks.values()), "undercut days")
    sig = {}
    with Pool(6) as pool:
        for res in pool.imap_unordered(m1_sig, list(tasks.items()), chunksize=4):
            for s_, d_, fh, vp in res:
                sig[(s_, d_)] = (fh, vp)
    rec1 = np.array([bool(q and q[0] < 0 and q[1] > 0) for q in (sig.get((sym[rec_day[r]], D[rec_day[r]])) for r in recs)], bool)
    log("1m signatures", len(sig), "SPRING1M reclaims", int(rec1.sum()))
    spr_by_zone = {}
    for r, ok_ in zip(recs, rec1):
        if ok_:
            spr_by_zone.setdefault(zid[r], []).append(r)
    gp = np.flatnonzero(GP89 & (zid >= 0)); gp = gp[np.isin(zid[gp], up)]; p_by_zone = {}
    for p in gp:
        p_by_zone.setdefault(zid[p], []).append(p)
    rows = []
    for k, b in zip(up, bkr):
        S = spr_by_zone.get(k, []); P = [p for p in p_by_zone.get(k, []) if b - p <= 20]
        rows.append((b, len(S) > 0, len(P) > 0, any(0 < p - r <= 15 for p in P for r in S)))
    E = pd.DataFrame(rows, columns=["j", "spring", "p89", "chain"]); j = E.j.to_numpy()
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[EL]):
        g_ = np.flatnonzero(EL & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    E = E.assign(sym=sym[j], tk=tk[j], d=D[j], yr=yrs[j], M=M[j], raw60=bk.R2[j], band=bk.band[j], cell=pd.Series(yrs[j]) + "_" + pd.Series(dvq[j]).astype(str) + "_"
                 + pd.Series(np.asarray(bk.aq(j))).astype(str))
    res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}

    def save():
        json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)

    def contrast(X, Y):
        cm = Y.groupby("cell").M.mean(); ref = X.cell.map(cm); k_ = ref.notna().to_numpy(); X = X[k_]; x = (X.M - ref[k_]).to_numpy()
        T = {"n_arm": int(len(k_)), "dropped_no_cell": int((~k_).sum())}
        for w in WIN:
            m = W[w][X.j.to_numpy()]
            if m.sum() < 5:
                T[w] = {"n": int(m.sum())}; continue
            xx = x[m]; dd = X.d.to_numpy()[m]; Mw = X.M.to_numpy()[m]; yd = pd.Series(xx).groupby(dd.astype("U4")).mean()
            o_ = np.argsort(-Mw)
            T[w] = {"mean": r3(xx.mean()), "median": r3(np.median(xx)), "n": int(m.sum()), "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(X.tk.to_numpy()[m]))),
                    "block_bound": r3(block_bound(xx, dd, ALPHA, SIDE)) if m.sum() >= 20 else None, "day_bound": r3(day_bound(xx, dd, ALPHA, SIDE)) if m.sum() >= 20 else None,
                    "drop_top3": r3(xx[o_[3:]].mean()) if m.sum() > 3 else None, "drop_top5": r3(xx[o_[5:]].mean()) if m.sum() > 5 else None,
                    "years_pos": f"{int((yd > 0).sum())}/{len(yd)}", "years": yd.round(3).to_dict(),
                    "raw60_mean": r3(np.nanmean(X.raw60.to_numpy()[m])), "raw60_median": r3(np.nanmedian(X.raw60.to_numpy()[m])),
                    "P_raw60_ge30": r3((X.raw60.to_numpy()[m] >= 30).mean() * 100)}
        return T

    def verdict(T):
        V = T["VERIFY"]
        if V.get("mean") is None or V.get("block_bound") is None:
            return "NULL (too few)"
        sup = (V["mean"] >= 0.5 and V["block_bound"] > 0 and V["median"] > 0 and (V["drop_top3"] or -1) > 0 and int(V["years_pos"].split("/")[0]) >= 6
               and V["days"] >= 60 and V["tickers"] >= 50)
        return "SUPPORTED" if sup else "WEAK" if V["mean"] >= 0.19 and V["day_bound"] > 0 else "NULL"

    S21 = E[E.band == 0]; chain = S21[S21.chain]; base1 = S21; base2 = S21[S21.spring]
    T1 = contrast(chain, base1)
    v1 = T1["VERIFY"].get("mean"); nv = T1["VERIFY"].get("n", 0); stop = v1 is None or v1 < FT or nv < FTN
    T1["first_test"] = {"VERIFY_H1_mean": v1, "VERIFY_n": nv, "STOP": bool(stop)}; T1["verdict"] = "NULL (first-test STOP)" if stop else verdict(T1)
    res["tests"]["H1"] = T1; save(); log("H1", T1["verdict"], {w: {k: T1[w].get(k) for k in ("mean", "median", "n", "days", "tickers", "block_bound", "day_bound", "drop_top3", "years_pos")} for w in WIN})
    if stop:
        res["tests"]["H2"] = {"verdict": "NULL (first-test STOP — not read)"}
    else:
        T2 = contrast(chain, base2); T2["verdict"] = verdict(T2); res["tests"]["H2"] = T2
        log("H2", T2["verdict"], {w: {k: T2[w].get(k) for k in ("mean", "median", "n", "days", "block_bound", "day_bound", "drop_top3", "years_pos")} for w in WIN})
    save()
    DS = res["descriptive"]

    def brief(T):
        return {w: {k: T[w].get(k) for k in ("mean", "median", "n", "days", "block_bound", "drop_top3", "years_pos", "raw60_mean", "P_raw60_ge30")} for w in WIN}
    DS["sub21_spring_BO_vs_goodBO"] = brief(contrast(base2, base1)); DS["sub21_P89_BO_vs_goodBO"] = brief(contrast(S21[S21.p89], base1))
    for b, bn in ((1, "21-89"), (2, ">=89")):
        Bb = E[E.band == b]; DS[f"chain_{bn}_vs_goodBO"] = brief(contrast(Bb[Bb.chain], Bb))
    DS["chain_all_bands_vs_goodBO"] = brief(contrast(E[E.chain], E))
    for k, v in DS.items():
        log(k, v)
    save(); log("done", {hh: t["verdict"] for hh, t in res["tests"].items()})


if __name__ == "__main__":
    main()
