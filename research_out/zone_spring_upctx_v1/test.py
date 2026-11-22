"""ZONE_SPRING_UPCTX_V1 — sealed test (spec.json / SPEC.md). Zone-type + exit definitions copied from research_out/zone_4type/fakeout_by_type.py,
SPRING1M reclaim from research_out/chain_sub21_v1/test.py.
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/zone_spring_upctx_v1/test.py <seal16>"""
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
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; FTN = SPEC["first_test_min_n"]; OVL = SPEC["first_test_overlap"]; SIDE = +1


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1]); n = bk.n; c = bk.c; h = bk.h; l = bk.l; D = bk.D; idx = np.arange(n)
    M = bk.market_excess(); EL = bk.ok & np.isfinite(M); sym = bk.B["sym"].to_numpy(); tk = bk.tk; atr = bk.atrp; eos = bk.ends_of
    av = bk.B["avg_vol_20d"].to_numpy(float); v = np.nan_to_num(bk.B["volume"].to_numpy(float))
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos = idx - starts[sid]; avp = np.r_[np.nan, av[:-1]]; avp[starts] = np.nan
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, atr, starts, ends); Z0, ZB, ZL, ZLO, ZHI = map(np.asarray, (Z0, ZB, ZL, ZLO, ZHI)); zid = np.asarray(zid)
    ZT = pd.read_parquet(f"{RO}/zone_accum_v1/data/zones_type.parquet"); assert len(ZT) == len(Z0) and (ZT.z0_d.to_numpy() == D[Z0]).all()
    # ---- context + subtype at Z0 (verbatim from fakeout_by_type.py)
    e200 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
    pc = np.r_[np.nan, c[:-1]]; pc[starts] = np.nan; red = c < pc; csv = np.r_[0, np.cumsum(v)]; csr = np.r_[0, np.cumsum(v * red)]
    s0 = Z0 - 19; dvs = (csr[Z0 + 1] - csr[s0]) / np.where(csv[Z0 + 1] - csv[s0] > 0, csv[Z0 + 1] - csv[s0], np.nan)
    ctx = np.where(pos[Z0] < 250, "NA", np.where((c[Z0] < e200[Z0]) & (ZT.offhi.to_numpy() >= 0.25), "DOWN", np.where((c[Z0] > e200[Z0]) & (ZT.r120.to_numpy() >= 0.20), "UP", "NEUTRAL")))
    yz = pd.Series(D[Z0]).str[:4]
    side = pd.Series(dvs).groupby(yz).transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=["DEMAND", "MIXED", "SUPPLY"])).astype(str).to_numpy()
    sub = np.where(ctx == "UP", np.where(side == "DEMAND", "REACC", np.where(side == "SUPPLY", "DIST", "UP_MIXED")), ctx)
    # ---- spring rows: DOWN exit returned inside ≤ 5 bars
    ex = np.flatnonzero((ZL == -1) & (ZB >= 0)); rows = []
    for k in ex:
        b = ZB[k]
        for L in range(1, 6):
            r = b + L
            if r >= eos[b]:
                break
            if c[r] >= ZLO[k]:
                if EL[r]:
                    rows.append((k, b, r, L))
                break
    E = pd.DataFrame(rows, columns=["k", "b", "r", "lag"]); r_ = E.r.to_numpy(); b_ = E.b.to_numpy(); k_ = E.k.to_numpy()
    E["ctx"] = ctx[k_]; E["sub"] = sub[k_]
    ext = (ZLO[k_] - c[b_]) / (atr[b_] * c[b_]); vrel = v[b_] / avp[b_]
    E["strength"] = np.where((ext >= 1) & (vrel >= 1.5), "strong", np.where((ext < 0.75) & (vrel < 1.5), "weak", "mid"))
    log("spring rows", len(E), E.ctx.value_counts().to_dict())
    # ---- cells, liquid-500, windows
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[EL]):
        g_ = np.flatnonzero(EL & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band)
    cellf = lambda j: pd.Series(yrs[j]).str.cat([pd.Series(band[j]).astype(str), pd.Series(aq[j]).astype(str), pd.Series(dvq[j]).astype(str)], sep="_").to_numpy()
    L500 = (pd.Series(dv).where(EL).groupby(D).rank(ascending=False).to_numpy() <= 500)
    W = {w: bk.in_window(idx, a, b) for w, (a, b) in WIN.items()}
    E = E.assign(j=r_, M=M[r_], d=D[r_], tk=tk[r_], raw60=bk.R2[r_], band=band[r_], cell=cellf(r_), l500=L500[r_])
    # base H1: in-box rows of UP-context zones, not an arm row
    act = np.flatnonzero((zid >= 0) & EL); zk = zid[act]; ib = (c[act] >= ZLO[zk]) & (c[act] <= ZHI[zk]) & (ctx[zk] == "UP")
    act = act[ib]; isarm = np.zeros(n, bool); isarm[r_] = True; act = act[~isarm[act]]
    B1 = pd.DataFrame({"j": act, "M": M[act], "cell": cellf(act), "l500": L500[act]}); log("H1 base in-box rows (UP ctx)", len(B1))
    ARM = E[E.ctx == "UP"].copy(); B2 = E[E.ctx.isin(["DOWN", "NEUTRAL"])].copy()
    res = {"spec": f"seal {SEAL}", "first_test": {}, "tests": {}, "descriptive": {}}

    def save():
        json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)

    def contrast(X, Y):
        cm = Y.groupby("cell").M.mean(); ref = X.cell.map(cm); kk = ref.notna().to_numpy(); X = X[kk]; x = (X.M - ref[kk]).to_numpy()
        T = {"n_arm": int(len(kk)), "dropped_no_cell": int((~kk).sum())}
        for w in WIN:
            m = W[w][X.j.to_numpy()]
            if m.sum() < 5:
                T[w] = {"n": int(m.sum())}; continue
            xx = x[m]; dd = X.d.to_numpy()[m]; Mw = X.M.to_numpy()[m]; yd = pd.Series(xx).groupby(dd.astype("U4")).mean(); o_ = np.argsort(-Mw)
            T[w] = {"mean": r3(xx.mean()), "median": r3(np.median(xx)), "n": int(m.sum()), "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(X.tk.to_numpy()[m]))),
                    "block_bound": r3(block_bound(xx, dd, ALPHA, SIDE)) if m.sum() >= 20 else None, "day_bound": r3(day_bound(xx, dd, ALPHA, SIDE)) if m.sum() >= 20 else None,
                    "drop_top3": r3(xx[o_[3:]].mean()) if m.sum() > 3 else None, "drop_top5": r3(xx[o_[5:]].mean()) if m.sum() > 5 else None,
                    "years_pos": f"{int((yd > 0).sum())}/{len(yd)}", "years": yd.round(3).to_dict(),
                    "M_mean": r3(Mw.mean()), "raw60_mean": r3(np.nanmean(X.raw60.to_numpy()[m])), "raw60_median": r3(np.nanmedian(X.raw60.to_numpy()[m]))}
        return T

    def verdict(T):
        V = T["VERIFY"]
        if V.get("mean") is None or V.get("block_bound") is None:
            return "NULL (too few)"
        sup = (V["mean"] >= 0.5 and V["block_bound"] > 0 and V["median"] > 0 and (V["drop_top3"] or -1) > 0 and int(V["years_pos"].split("/")[0]) >= 6
               and V["days"] >= 60 and V["tickers"] >= 50)
        return "SUPPORTED" if sup else "WEAK" if V["mean"] >= 0.19 and V["day_bound"] > 0 else "NULL"

    # ---- first test (a): overlap with SPRING1M reclaims (VERIFY arm rows)
    p20 = pd.Series(l).groupby(sid).transform(lambda x: x.shift(1).rolling(20, min_periods=20).min()).to_numpy()
    und = (l < p20) & (pos >= 21); rec_day = np.full(n, -1)
    for u in np.flatnonzero(und):
        for r in range(u, min(u + 4, ends[sid[u]])):
            if c[r] > p20[u]:
                if rec_day[r] < 0:
                    rec_day[r] = u
                break
    AV = ARM[W["VERIFY"][ARM.j.to_numpy()]]; recd = rec_day[AV.j.to_numpy()] >= 0; ov_daily = float(recd.mean()) if len(AV) else np.nan
    FA = {"n_VERIFY_arm": int(len(AV)), "overlap_daily_reclaim": r3(ov_daily)}
    if ov_daily >= OVL:
        tasks = {}
        for u in np.unique(rec_day[AV.j.to_numpy()[recd]]):
            tasks.setdefault(sym[u], []).append(D[u])
        sig = {}
        with Pool(6) as pool:
            for out in pool.imap_unordered(m1_sig, list(tasks.items()), chunksize=4):
                for s_, d_, fh, vp in out:
                    sig[(s_, d_)] = (fh, vp)
        js = AV.j.to_numpy()
        s1 = np.array([bool(rec_day[j] >= 0 and (q := sig.get((sym[rec_day[j]], D[rec_day[j]]))) and q[0] < 0 and q[1] > 0) for j in js], bool)
        FA["overlap_SPRING1M"] = r3(float(s1.mean())); ov = float(s1.mean())
    else:
        FA["overlap_SPRING1M"] = f"< {r3(ov_daily)} (daily reclaim superset below {OVL}; 1m not needed)"; ov = ov_daily
    FA["STOP_a"] = bool(ov >= OVL); res["first_test"]["a_overlap"] = FA; save(); log("first test (a)", FA)
    T1 = contrast(ARM, B1); v1 = T1["VERIFY"].get("mean"); nv = T1["VERIFY"].get("n", 0)
    stop_b = v1 is None or v1 < FT or nv < FTN
    res["first_test"]["b_verify_H1"] = {"VERIFY_H1_mean": v1, "VERIFY_n": nv, "STOP_b": bool(stop_b)}
    stop = FA["STOP_a"] or stop_b
    T1["verdict"] = ("NULL (first-test STOP: redundant with SPRING1M)" if FA["STOP_a"] else "NULL (first-test STOP)") if stop else verdict(T1)
    res["tests"]["H1"] = T1; save()
    log("H1", T1["verdict"], {w: {kk: T1[w].get(kk) for kk in ("mean", "median", "n", "days", "tickers", "block_bound", "day_bound", "drop_top3", "years_pos")} for w in WIN})
    if stop:
        res["tests"]["H2"] = {"verdict": "NULL (first-test STOP — not read)"}
    else:
        T2 = contrast(ARM, B2); T2["verdict"] = verdict(T2); res["tests"]["H2"] = T2
        log("H2", T2["verdict"], {w: {kk: T2[w].get(kk) for kk in ("mean", "median", "n", "days", "block_bound", "day_bound", "drop_top3", "years_pos")} for w in WIN})
    save()
    DS = res["descriptive"]

    def brief(T):
        return {w: {kk: T[w].get(kk) for kk in ("mean", "median", "n", "days", "block_bound", "drop_top3", "years_pos", "raw60_mean", "raw60_median")} for w in WIN}
    for s_ in ("REACC", "DIST", "UP_MIXED"):
        DS[f"sub_{s_}_vs_inbox"] = brief(contrast(ARM[ARM["sub"] == s_], B1))
    for s_ in ("weak", "mid", "strong"):
        DS[f"strength_{s_}_vs_inbox"] = brief(contrast(ARM[ARM.strength == s_], B1))
    for bb, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
        DS[f"band_{bn}_vs_inbox"] = brief(contrast(ARM[ARM.band == bb], B1))
    DS["lag_1-2_vs_inbox"] = brief(contrast(ARM[ARM.lag <= 2], B1)); DS["lag_3-5_vs_inbox"] = brief(contrast(ARM[ARM.lag >= 3], B1))
    DS["liquid500_vs_inbox_l500"] = brief(contrast(ARM[ARM.l500], B1[B1.l500]))
    DS["other_ctx_spring_vs_inbox_UPctx (reference)"] = brief(contrast(B2, B1))
    for kk, vv in DS.items():
        log(kk, vv)
    save(); log("done", {hh: t["verdict"] for hh, t in res["tests"].items()})


if __name__ == "__main__":
    main()
