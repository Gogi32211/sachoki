"""SPRING1M_ZONE_V1 — sealed test (spec.json / SPEC.md). Definitions imported from research_out/zone_1m_anatomy/spring_zone.py @ ab3069ec.
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/spring1m_zone_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/zone_1m_anatomy")
import numpy as np, pandas as pd, duckdb  # noqa: E401
from multiprocessing import Pool  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402
from spring_zone import zones_v2, m1_sig  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; BAR = 0.19; SIDE = +1


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1]); n = bk.n; c = bk.c; h = bk.h; l = bk.l; D = bk.D; idx = np.arange(n); tk = bk.tk
    M = bk.market_excess(); EL = bk.ok & np.isfinite(M); sym = bk.B["sym"].to_numpy(); av = bk.B["avg_vol_20d"].to_numpy(float)
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, bk.atrp, starts, ends)
    pos_in = idx - starts[sid]
    p20 = pd.Series(l).groupby(sid).transform(lambda x: x.shift(1).rolling(20, min_periods=20).min()).to_numpy()
    und = (l < p20) & (pos_in >= 21); rec_day = np.full(n, -1)
    for u in np.flatnonzero(und):
        for r in range(u, min(u + 4, ends[sid[u]])):
            if c[r] > p20[u]:
                if rec_day[r] < 0:
                    rec_day[r] = u
                break
    REC = rec_day >= 0
    con = duckdb.connect(); con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
    con.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
    S = con.execute("""select d, close from (select cast(date as varchar)[:10] d, close from h.bars where ticker='SPY' and date <= '2021-12-31'
        qualify row_number() over (partition by date order by universe)=1 union all select cast(date as varchar)[:10] d, close from p.bars where ticker='SPY'
        and date >= '2022-01-01' qualify row_number() over (partition by date order by universe)=1) order by d""").fetchdf()
    S["e"] = S.close.ewm(span=89, adjust=False).mean(); S["below"] = S.close < S.e
    S["cross"] = (~S.below) & S.below.shift(1).fillna(False); S["rec5"] = S.cross.rolling(5, min_periods=1).max().astype(bool)
    S["state"] = np.where(S.below, "below", np.where(S.rec5, "reclaim", "above")); S["ep"] = S.cross.cumsum(); S["ret"] = S.close.pct_change()
    spy = dict(zip(S.d, S.state)); spyep = dict(zip(S.d, S.ep)); spyret = dict(zip(S.d, S.ret))
    SPY = np.array([spy.get(d, "na") for d in D]); EP = np.array([spyep.get(d, -1) for d in D])
    # beta60
    rs = np.r_[np.nan, c[1:] / c[:-1] - 1]; rs[starts] = np.nan; rm = np.array([spyret.get(d, np.nan) for d in D])
    ok = np.isfinite(rs) & np.isfinite(rm); x = np.where(ok, rm, 0); y = np.where(ok, rs, 0)
    cs = {k: np.r_[0, np.cumsum(v)] for k, v in (("n", ok.astype(float)), ("x", x), ("y", y), ("xy", x * y), ("xx", x * x))}
    lo_i = np.maximum(idx - 59, starts[sid]); W_ = {k: v[idx + 1] - v[lo_i] for k, v in cs.items()}
    with np.errstate(all="ignore"):
        nn = W_["n"]; cov = W_["xy"] / nn - W_["x"] / nn * W_["y"] / nn; var = W_["xx"] / nn - (W_["x"] / nn) ** 2; beta = np.where(nn >= 40, cov / var, np.nan)
    R = duckdb.connect().execute("""select sym, d, rank() over (partition by d order by close*avg_vol_20d desc) rk
        from read_parquet('/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet') where close >= 8 and close*avg_vol_20d >= 3e6""").df()
    R["d"] = R.d.astype(str); R = R[R.rk <= 500]; L5 = np.zeros(n, bool); r5 = bk.rows_of("sym", R.sym.to_numpy(), R.d.to_numpy()); L5[r5[r5 >= 0]] = True
    W = {w: bk.in_window(idx, a, b) for w, (a, b) in WIN.items()}; VH = W["VERIFY"] | W["HOLDOUT"]
    # 1m signature for undercut days whose reclaim falls on a study row (zone or not), VERIFY/HOLDOUT
    def recent_rows(mask, k=10):
        cs_ = np.r_[0, np.cumsum(mask)]; lo_ = np.maximum(idx - (k - 1), starts[sid]); return (cs_[idx + 1] - cs_[lo_]) > 0
    # reclaim days that can feed a study row within the next 10 sessions: reclaim r with some study row in r..r+9
    st_rows = EL & L5 & VH; cs_s = np.r_[0, np.cumsum(st_rows)]; hi_ = np.minimum(idx + 10, ends[sid])
    feed = REC & ((cs_s[hi_] - cs_s[idx]) > 0); u_days = np.unique(rec_day[feed])
    tasks = {}
    for u in u_days:
        tasks.setdefault(sym[u], []).append(D[u])
    log("1m tasks", len(tasks), "symbols", len(u_days), "undercut days")
    sig = {}
    with Pool(6) as pool:
        for res in pool.imap_unordered(m1_sig, list(tasks.items()), chunksize=4):
            for s_, d_, fh, vp in res:
                sig[(s_, d_)] = (fh, vp)
    FH = np.full(n, np.nan); VP = np.full(n, np.nan)
    for u in u_days:
        q = sig.get((sym[u], D[u]))
        if q:
            FH[u], VP[u] = q
    ru = np.maximum(rec_day, 0); REC1M = REC & (FH[ru] < 0) & (VP[ru] > 0)
    SPR = recent_rows(REC); SPR1 = recent_rows(REC1M)
    log("1m signatures", len(sig), "REC1M", int(REC1M.sum()))
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1); bq = np.full(n, -1)
    for yy in np.unique(yrs[EL]):
        g = np.flatnonzero(EL & (yrs == yy)); qs = np.quantile(dv[g], [.2, .4, .6, .8]); dvq[g] = np.searchsorted(qs, dv[g], side="right")
        gb = g[np.isfinite(beta[g])]
        if len(gb) > 50:
            qb = np.quantile(beta[gb], [.2, .4, .6, .8]); bq[gb] = np.searchsorted(qb, beta[gb], side="right")
    aq = np.full(n, -1); aq[EL] = np.asarray(bk.aq(idx[EL]))
    pos = (c - LO) / (HI - LO); pdc = np.where(np.isfinite(pos), np.clip(np.floor(pos * 10), 0, 9), -1).astype(int)
    base_ok = EL & L5 & (SPY != "na") & (bq >= 0)
    ZR = base_ok & (zid >= 0); NZ = base_ok & (zid < 0)

    def frame(mask, use_pd):
        j = np.flatnonzero(mask)
        key = pd.Series(yrs[j]) + "_" + pd.Series(dvq[j]).astype(str) + "_" + pd.Series(aq[j]).astype(str) + "_" + pd.Series(bq[j]).astype(str)
        if use_pd:
            key = key + "_" + pd.Series(pdc[j]).astype(str)
        return pd.DataFrame({"j": j, "cell": key.to_numpy(), "M": M[j], "d": D[j]})

    res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}

    def save():
        json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)

    def contrast(arm, base, episodes=False):
        cm = base.groupby("cell").M.mean(); ref = arm.cell.map(cm).to_numpy(); keep = np.isfinite(ref)
        a = arm[keep]; X = a.M.to_numpy() - ref[keep]; jj = a.j.to_numpy()
        T = {"n_arm": int(len(arm)), "dropped_no_cell": int((~keep).sum())}
        for w in WIN:
            m = W[w][jj]
            if w == "MINE" or m.sum() < 20:
                T[w] = {"n": int(m.sum())}; continue
            x = X[m]; dd = D[jj][m]; yd = pd.Series(x).groupby(dd.astype("U4")).mean()
            T[w] = {"mean": r3(x.mean()), "median": r3(np.median(x)), "n": int(m.sum()), "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(tk[jj][m]))),
                    "block_bound": r3(block_bound(x, dd, ALPHA, SIDE)), "day_bound": r3(day_bound(x, dd, ALPHA, SIDE)),
                    "years_pos": f"{int((yd > 0).sum())}/{len(yd)}", "years": yd.round(3).to_dict(),
                    "raw_book60_mean": r3(np.nanmean(bk.R2[jj][m])), "raw_book60_median": r3(np.nanmedian(bk.R2[jj][m]))}
            if episodes:
                ep = pd.Series(x).groupby(EP[jj][m]).mean(); T[w]["episodes"] = int(len(ep)); T[w]["episodes_pos_share"] = r3((ep > 0).mean())
        return T

    def verdict(T, h2=False):
        V = T["VERIFY"]; ho = T["HOLDOUT"].get("mean")
        if V.get("mean") is None:
            return "NULL (too few)"
        ok = (V["mean"] >= BAR and V["block_bound"] > 0 and int(V["years_pos"].split("/")[0]) >= 6 and V["tickers"] >= 100 and ho is not None and ho > 0
              and (V["days"] >= 100 and (V.get("episodes_pos_share") or 0) >= 0.6 if h2 else V["days"] >= 200))
        return "SUPPORTED" if ok else "WEAK" if V["mean"] >= BAR / 2 and V["day_bound"] > 0 else "NULL"

    FZ = frame(ZR, True)
    arm1 = FZ[SPR1[FZ.j]]; base1 = FZ[~SPR[FZ.j]]
    T1 = contrast(arm1, base1)
    rc = SPY[FZ.j] == "reclaim"; T2 = contrast(arm1[SPY[arm1.j] == "reclaim"], base1[SPY[base1.j] == "reclaim"], episodes=True)
    v1 = T1["VERIFY"].get("mean"); stop = v1 is None or v1 < FT
    for hname, T, h2 in (("H1", T1, False), ("H2", T2, True)):
        T["first_test"] = {"VERIFY_H1": v1, "STOP": bool(stop)}
        T["verdict"] = "NULL (first-test STOP)" if stop else verdict(T, h2)
        res["tests"][hname] = T; save()
        log(hname, T["verdict"], {w: {k_: T[w].get(k_) for k_ in ("mean", "median", "n", "days", "block_bound", "day_bound", "years_pos", "episodes", "episodes_pos_share")} for w in ("VERIFY", "HOLDOUT")})
    DS = res["descriptive"]

    def brief(T):
        return {w: {k_: T[w].get(k_) for k_ in ("mean", "median", "n", "days", "block_bound", "years_pos")} for w in ("VERIFY", "HOLDOUT")}
    FN = frame(NZ, False)
    DS["outside_zone_SPRING1M"] = brief(contrast(FN[SPR1[FN.j]], FN[~SPR[FN.j]]))
    DS["outside_zone_SPRING1M_reclaim"] = brief(contrast(FN[SPR1[FN.j] & (SPY[FN.j] == "reclaim")], FN[~SPR[FN.j] & (SPY[FN.j] == "reclaim")]))
    DS["zone_SPRING_no1m"] = brief(contrast(FZ[SPR[FZ.j] & ~SPR1[FZ.j]], base1))
    DS["zone_reclaim_day_1m"] = brief(contrast(FZ[REC1M[FZ.j]], base1))
    for st in ("below", "above"):
        DS[f"zone_SPRING1M_SPY_{st}"] = brief(contrast(arm1[SPY[arm1.j] == st], base1[SPY[base1.j] == st]))
    for b, bn in enumerate(("<21", "21-89", ">=89")):
        DS[f"band_{bn}"] = brief(contrast(arm1[bk.band[arm1.j] == b], base1))
    for k_, v_ in DS.items():
        log(k_, v_)
    save(); log("done", {hh: t["verdict"] for hh, t in res["tests"].items()})


if __name__ == "__main__":
    main()
