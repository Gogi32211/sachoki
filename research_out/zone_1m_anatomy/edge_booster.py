"""EDGE_BOOSTER — does zone / spring / P89 context strengthen our Edge setups? (descriptive, user 2026-11-22 "ki, daiwye edge-booster gegma")

Fires = lake Edge atoms kind 'edge' family EDGE (hist setups 2004-21, stamped on the signal bar t), full Book21 universe, outcomes READ
for 2004-01..2012-12 (MINE) ONLY. Entry = Book21 next open, Book60, M = market-excess.
Context at t (all causal, from spring_zone / sequence definitions):
  ZONE   active zone v2 at t (zid[t] >= 0)
  ZS     ZONE and a SPRING1M reclaim r inside the same zone with t-9 <= r <= t (1m: undercut day first hour < 0, close > VWAP)
  ZSP    ZS and a GOOD P89 p inside the same zone with r < p <= t, p - r <= 15
Arm X vs same setup fires NOT in a zone (zid[t] < 0), cell = year × $vol q × ATR q × price band. Δ day-clustered bootstrap CI.
FIRST TEST per setup: share of fires in ZONE > 80 % → dropped (context not separable). Pooled (all setups, per-setup refs):
Δ(ZONE) < +0.5 → STOP for the whole idea (ZS / ZSP still printed, labelled).
Bar (per arm): Δ ≥ +0.5, median Δ > 0, drop-top3 > 0, ≥ 6/9 years, ≥ 2 distinct setups with the same sign and CI > 0.
usage: nice -n 15 backend/.venv/bin/python research_out/zone_1m_anatomy/edge_booster.py"""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, H)
import numpy as np, pandas as pd, pyarrow.parquet as pq  # noqa: E401
from multiprocessing import Pool  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
from spring_zone import zones_v2, m1_sig  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"; A = f"{LAKE}/atoms"
LO_D, HI_D = "2004-01-02", "2012-12-31"; rng = np.random.default_rng(20261122); MINFIRE = 300


def main():
    bk = Book21(first=LO_D, last="2026-10-28"); n = bk.n; c = bk.c; h = bk.h; l = bk.l; o = bk.o; D = bk.D; idx = np.arange(n)
    M = bk.market_excess(); EL = bk.ok & np.isfinite(M); sym = bk.B["sym"].to_numpy(); av = bk.B["avg_vol_20d"].to_numpy(float); vol = bk.B["volume"].to_numpy(float)
    atr = bk.atrp; tk = np.asarray(bk.tk)
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos_in = idx - starts[sid]
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, atr, starts, ends)
    W = bk.in_window(idx, LO_D, HI_D); U = EL & W
    # ---- map lake rows → Book21 rows via (ticker code, day index)
    dic = pq.read_table(f"{LAKE}/bars_1d.parquet", columns=["ticker"], read_dictionary=["ticker"]).column("ticker").combine_chunks().dictionary.to_pylist()
    code = {t: i for i, t in enumerate(dic)}; days = json.load(open(f"{A}/days.json")); dpos = {d: i for i, d in enumerate(days)}
    bkey = pd.Series(tk).map(code).fillna(-1).to_numpy(np.int64) * 10000 + pd.Series(D).map(dpos).fillna(-1).to_numpy(np.int64)
    bkey[~U] = -1; order = np.argsort(bkey); bks = bkey[order]
    tid = np.load(f"{A}/tid.npy", mmap_mode="r"); day = np.load(f"{A}/day.npy", mmap_mode="r"); ip = np.load(f"{A}/indptr.npy"); RW = np.load(f"{A}/rows.npy", mmap_mode="r")
    meta = json.load(open(f"{A}/atoms.json"))
    d_lo, d_hi = dpos.get(LO_D, np.searchsorted(days, LO_D)), np.searchsorted(days, HI_D, "right")
    fires = {}
    for a, (nm, kd, fm) in enumerate(zip(meta["names"], meta["kind"], meta["family"])):
        if kd != "edge" or fm != "EDGE":
            continue
        r = np.asarray(RW[ip[a]:ip[a + 1]]); dd = np.asarray(day[r]); r = r[(dd >= d_lo) & (dd < d_hi)]
        if len(r) < MINFIRE:
            continue
        key = np.asarray(tid[r]).astype(np.int64) * 10000 + np.asarray(day[r]).astype(np.int64)
        p = np.searchsorted(bks, key); p = np.clip(p, 0, len(bks) - 1); hit = bks[p] == key
        rows = order[p[hit]]
        if len(rows) >= MINFIRE:
            fires[nm] = np.unique(rows)
    log("setups", len(fires), "fires", sum(len(v) for v in fires.values()))
    allf = np.unique(np.concatenate(list(fires.values())))
    # ---- spring (1m) + good P89 context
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
    avp = np.r_[np.nan, av[:-1]]; avp[starts] = np.nan; cpos = (c - l) / np.where(h > l, h - l, np.nan)
    GP89 = (o < e89) & (c > e89) & (pos_in >= 178) & (vol >= 1.3 * avp) & (cpos >= 2 / 3)
    # reclaims inside a zone within 9 sessions before some in-zone fire
    zf = allf[zid[allf] >= 0]; need = np.zeros(n, bool)
    for k in range(10):
        rr = zf - k; ok = (rr >= starts[sid[zf]]) & (zid[np.maximum(rr, 0)] == zid[zf]); need[rr[ok]] = True
    recs = np.flatnonzero(need & REC)
    tasks = {}
    for u in np.unique(rec_day[recs]):
        tasks.setdefault(sym[u], []).append(D[u])
    log("1m tasks", len(tasks), "symbols", sum(len(v) for v in tasks.values()), "undercut days")
    sig = {}
    with Pool(6) as pool:
        for res in pool.imap_unordered(m1_sig, list(tasks.items()), chunksize=4):
            for s_, d_, fh, vp in res:
                sig[(s_, d_)] = (fh, vp)
    R1 = np.zeros(n, bool)
    for r in recs:
        q = sig.get((sym[rec_day[r]], D[rec_day[r]]))
        R1[r] = bool(q and q[0] < 0 and q[1] > 0)
    log("SPRING1M reclaims", int(R1.sum()))
    ZONE = np.zeros(n, bool); ZONE[allf] = zid[allf] >= 0
    ZS = np.zeros(n, bool); ZSP = np.zeros(n, bool)
    for t in zf:
        z = zid[t]; lo_ = max(t - 9, starts[sid[t]]); rs = [r for r in range(lo_, t + 1) if R1[r] and zid[r] == z]
        if rs:
            ZS[t] = True
            ps = [p for p in range(min(rs) + 1, t + 1) if GP89[p] and zid[p] == z and any(0 < p - r <= 15 for r in rs)]
            ZSP[t] = len(ps) > 0
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[U]):
        g_ = np.flatnonzero(U & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    aq = np.full(n, -1); aq[allf] = np.asarray(bk.aq(allf))
    cell = pd.Series(yrs[allf]).str.cat([pd.Series(dvq[allf]).astype(str), pd.Series(aq[allf]).astype(str), pd.Series(bk.band[allf]).astype(str)], sep="_").to_numpy()
    CELL = dict(zip(allf, cell))

    def boot(x, dd):
        ud, di = np.unique(dd, return_inverse=True); s_ = np.bincount(di, x); w_ = np.bincount(di).astype(float)
        bs = [(lambda I: s_[I].sum() / w_[I].sum())(rng.integers(0, len(ud), len(ud))) for _ in range(600)]
        return float(np.percentile(bs, 2.5)), float(np.percentile(bs, 97.5))
    rows, pool_ = [], {k: [] for k in ("ZONE", "ZS", "ZSP")}
    for nm, f in sorted(fires.items()):
        inz = ZONE[f]; share = inz.mean(); base = f[~inz]
        rec = {"setup": nm, "fires": len(f), "zone_share": round(share * 100, 1), "M_all": round(M[f].mean(), 2), "M_notzone": round(M[base].mean(), 2) if len(base) else None}
        if share > 0.8 or len(base) < 100:
            rec["dropped"] = "zone share > 80 % or < 100 base"; rows.append(rec); continue
        cm = pd.Series(M[base]).groupby([CELL[j] for j in base]).mean()
        for arm, mask in (("ZONE", ZONE), ("ZS", ZS), ("ZSP", ZSP)):
            X = f[mask[f]]
            ref = pd.Series([CELL[j] for j in X]).map(cm).to_numpy(float); ok = np.isfinite(ref); X = X[ok]; x = M[X] - ref[ok]
            rec[f"n_{arm}"] = int(len(X))
            if len(X) < 30:
                continue
            lo_, hi_ = boot(x, D[X]); o_ = np.argsort(-M[X]); yd = pd.Series(x).groupby(yrs[X]).mean()
            rec.update({f"d_{arm}": round(x.mean(), 2), f"ci_{arm}": f"[{lo_:.2f}, {hi_:.2f}]", f"med_{arm}": round(float(np.median(x)), 2),
                        f"top3_{arm}": round(float(x[o_[3:]].mean()), 2), f"yrs_{arm}": f"{int((yd > 0).sum())}/{len(yd)}", f"lo_{arm}": lo_})
            pool_[arm].append(pd.DataFrame({"x": x, "d": D[X], "yr": yrs[X], "M": M[X], "setup": nm}))
        rows.append(rec)
    T = pd.DataFrame(rows); pd.set_option("display.width", 300); pd.set_option("display.max_columns", 40); pd.set_option("display.max_rows", 200)
    cols = ["setup", "fires", "zone_share", "M_notzone"] + [f"{p}_{a}" for a in ("ZONE", "ZS", "ZSP") for p in ("n", "d", "ci", "med", "top3", "yrs")]
    print(T[[c_ for c_ in cols if c_ in T]].to_string(index=False), flush=True)
    P = {}
    for arm, parts in pool_.items():
        if not parts:
            continue
        Q = pd.concat(parts); Qd = Q.groupby(["d", "setup"]).x.mean().reset_index()      # one value per (day, setup)
        lo_, hi_ = boot(Q.x.to_numpy(), Q.d.to_numpy()); yd = Q.groupby("yr").x.mean(); o_ = np.argsort(-Q.M.to_numpy())
        nsig = int(((T.get(f"lo_{arm}", pd.Series(dtype=float)) > 0) & (T.get(f"d_{arm}", pd.Series(dtype=float)) > 0)).sum())
        P[arm] = {"n": int(len(Q)), "days": int(Q.d.nunique()), "setups": int(Q.setup.nunique()), "delta": round(Q.x.mean(), 3), "ci95": f"[{lo_:.2f}, {hi_:.2f}]",
                  "median": round(float(Q.x.median()), 3), "drop_top3": round(float(Q.x.to_numpy()[o_[3:]].mean()), 3), "years_pos": f"{int((yd > 0).sum())}/{len(yd)}",
                  "years": yd.round(2).to_dict(), "setups_positive_ci": nsig,
                  "PASS": bool(Q.x.mean() >= 0.5 and Q.x.median() > 0 and Q.x.to_numpy()[o_[3:]].mean() > 0 and (yd > 0).sum() >= 6 and nsig >= 2)}
        log("POOLED", arm, P[arm])
    stop = "ZONE" not in P or P["ZONE"]["delta"] < 0.5
    log("FIRST TEST pooled ZONE delta", P.get("ZONE", {}).get("delta"), "STOP" if stop else "continue")
    T.drop(columns=[c_ for c_ in T if c_.startswith("lo_")]).to_csv(f"{H}/EDGE_BOOSTER_setups.csv", index=False)
    json.dump({"note": "descriptive; full Book21; outcomes 2004-01..2012-12 ONLY; base = same setup not in a zone, cell year×$vol q×ATR q×band",
               "first_test_STOP": bool(stop), "pooled": P}, open(f"{H}/EDGE_BOOSTER.json", "w"), indent=1, default=str, ensure_ascii=False)
    log("done")


if __name__ == "__main__":
    main()
