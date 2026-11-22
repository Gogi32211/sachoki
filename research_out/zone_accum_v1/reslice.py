"""ZONE_ACCUM_V1 step 2 — POST-HOC descriptive re-slice of the closed zone studies by zone TYPE (ACC / REACC / OTHER / NA),
run AFTER the spec seal (1459fc89). Nothing here can change a verdict; anything that shows is a candidate for a NEW sealed/forward test.
writes RESLICE.json / RESLICE.md"""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/zone_1m_anatomy")
import numpy as np, pandas as pd, pyarrow.parquet as pq  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound  # noqa: E402
from spring_zone import zones_v2  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
WIN = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"; A = f"{LAKE}/atoms"; ZA = f"{RO}/zone_1m_anatomy/data"
TYPES = ("ACC", "REACC", "OTHER", "NA")


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    bk = Book21(first="2003-09-10", last="2026-10-28"); n = bk.n; c = bk.c; h = bk.h; l = bk.l; D = bk.D; idx = np.arange(n)
    M = bk.market_excess(); EL = bk.ok & np.isfinite(M); tk = np.asarray(bk.tk); av = bk.B["avg_vol_20d"].to_numpy(float)
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos_in = idx - starts[sid]
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, bk.atrp, starts, ends); Z0, ZB, ZL = map(np.asarray, (Z0, ZB, ZL))
    ZT = pd.read_parquet(f"{H}/data/zones_type.parquet"); assert len(ZT) == len(Z0) and (ZT.z0_d.to_numpy() == D[Z0]).all(), "zone index mismatch"
    TY = ZT.TYPE.to_numpy(); log("zones", len(Z0), ZT.TYPE.value_counts().to_dict())
    W = {w: bk.in_window(idx, a, b) for w, (a, b) in WIN.items()}
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[EL]):
        g_ = np.flatnonzero(EL & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band)
    OUT = {}

    def table(name, rows_j, x, types, extra=None):
        """rows_j: frame rows of events; x: adjusted outcome; types: TYPE per event."""
        res = {}
        for w in WIN:
            m0 = W[w][rows_j]
            for t in TYPES + ("ALL",):
                m = m0 & ((types == t) if t != "ALL" else np.ones(len(types), bool)) & np.isfinite(x)
                if m.sum() < 10:
                    res[f"{w}|{t}"] = {"n": int(m.sum())}; continue
                xx = x[m]; dd = D[rows_j[m]]
                res[f"{w}|{t}"] = {"n": int(m.sum()), "mean": r3(xx.mean()), "median": r3(np.median(xx)), "days": int(len(np.unique(dd))),
                                   "lo95": r3(block_bound(xx, dd, 0.025, +1, nb=2000)) if m.sum() >= 30 else None,
                                   "hi95": r3(block_bound(xx, dd, 0.025, -1, nb=2000)) if m.sum() >= 30 else None}
        OUT[name] = res; log(name, {k: (v.get("n"), v.get("mean")) for k, v in res.items() if k.startswith("VERIFY")})

    def adj(rows_j, base_j, cellf):
        cb = pd.Series(M[base_j]).groupby(cellf(base_j)).mean(); ref = pd.Series(cellf(rows_j)).map(cb).to_numpy()
        return M[rows_j] - ref

    cell3 = lambda j: pd.Series(yrs[j]).str.cat([pd.Series(dvq[j]).astype(str), pd.Series(aq[j]).astype(str)], sep="_").to_numpy()
    cell4 = lambda j: pd.Series(cell3(j)).str.cat(pd.Series(band[j]).astype(str), sep="_").to_numpy()
    # ---- A. SEQUENCE (all zone UP exits, full universe) — zone index aligned
    S = pd.read_parquet(f"{ZA}/sequence_events_all.parquet"); j = S.j.to_numpy(); assert (D[j] == S.d.to_numpy()).all()
    ty = TY[S.zone.to_numpy()]; OUT["counts_UP_exits_by_type"] = pd.Series(ty).value_counts().to_dict()
    allup = j; good = j[S.good.to_numpy()]
    table("SEQ_allUP_vs_allUP", j, adj(j, allup, cell3), ty)
    g = S.good.to_numpy(); table("SEQ_goodBO_vs_allUP", j[g], adj(j[g], allup, cell3), ty[g])
    for arm in ("spring", "p89", "chain"):
        m = S[arm].to_numpy() & g; table(f"SEQ_{arm}_BO_vs_goodBO", j[m], adj(j[m], good, cell3), ty[m])
    b0 = band[j] == 0; m = S.chain.to_numpy() & g & b0; table("CHAIN_SUB21_chain_vs_goodBO_sub21", j[m], adj(j[m], j[g & b0], cell3), ty[m])
    # ---- B. WINNERS (SPRING1M first-per-zone events, liquid-500 2004-12)
    Wn = pd.read_parquet(f"{ZA}/winners_events.parquet"); jw = Wn.j.to_numpy(); assert (D[jw] == Wn.d.to_numpy()).all()
    tw = TY[Wn.zone.to_numpy()]; table("WINNERS_spring1m_events_vs_own", jw, adj(jw, jw, cell3), tw)
    OUT["WINNERS_top_decile_share_by_type"] = pd.crosstab(tw, Wn.win.to_numpy(), normalize="index").round(3).to_dict()
    # ---- C. GC_ZONE_UP (golden cross 0-25 bars after a zone UP exit; type of that zone), AMD excluded
    g_ = pd.Series(c).groupby(sid); e50 = g_.transform(lambda x: x.ewm(span=50, adjust=False).mean()).to_numpy(); e200 = g_.transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
    GC = (e50 > e200) & (np.r_[np.nan, e50[:-1]] <= np.r_[np.nan, e200[:-1]]) & (pos_in >= 400) & EL & (bk.B["sym"].to_numpy() != "AMD")
    zk = np.full(n, np.nan); ok = (ZL == 1) & (ZB >= 0); zk[ZB[ok]] = np.flatnonzero(ok)
    lastrow = np.where(np.isfinite(zk), idx, np.nan); lastrow = pd.Series(lastrow).groupby(sid).ffill().to_numpy(); zk = pd.Series(zk).groupby(sid).ffill().to_numpy()
    since = idx - lastrow; ARM = GC & (since >= 0) & (since <= 25)
    ja = np.flatnonzero(ARM); jo = np.flatnonzero(GC & ~ARM); tg = TY[zk[ja].astype(int)]
    table("GC_ZONE_UP_arm_vs_otherGC", ja, adj(ja, jo, cell4), tg)
    # ---- D. EDGE fires in an active zone vs the same setup outside zones (hist EDGE setups, ≥300 fires 2004-12)
    dic = pq.read_table(f"{LAKE}/bars_1d.parquet", columns=["ticker"], read_dictionary=["ticker"]).column("ticker").combine_chunks().dictionary.to_pylist()
    code = {t: i for i, t in enumerate(dic)}; days = json.load(open(f"{A}/days.json")); dpos = {d: i for i, d in enumerate(days)}
    bkey = pd.Series(tk).map(code).fillna(-1).to_numpy(np.int64) * 10000 + pd.Series(D).map(dpos).fillna(-1).to_numpy(np.int64)
    bkey[~EL] = -1; order = np.argsort(bkey); bks = bkey[order]
    tid = np.load(f"{A}/tid.npy", mmap_mode="r"); day = np.load(f"{A}/day.npy", mmap_mode="r"); ip = np.load(f"{A}/indptr.npy"); RW = np.load(f"{A}/rows.npy", mmap_mode="r")
    meta = json.load(open(f"{A}/atoms.json")); d_hi = np.searchsorted(days, "2012-12-31", "right")
    XS, TS, JS = [], [], []; nset = 0
    for a, (nm, kd, fm) in enumerate(zip(meta["names"], meta["kind"], meta["family"])):
        if kd != "edge" or fm != "EDGE":
            continue
        r = np.asarray(RW[ip[a]:ip[a + 1]])
        if (np.asarray(day[r]) < d_hi).sum() < 300:
            continue
        key = np.asarray(tid[r]).astype(np.int64) * 10000 + np.asarray(day[r]).astype(np.int64)
        p = np.clip(np.searchsorted(bks, key), 0, len(bks) - 1); hit = bks[p] == key; rows = np.unique(order[p[hit]])
        if len(rows) < 300:
            continue
        inz = zid[rows] >= 0; ri = rows[inz]; ro = rows[~inz]
        if len(ri) < 5 or len(ro) < 50:
            continue
        nset += 1; XS.append(adj(ri, ro, cell4)); TS.append(TY[zid[ri]]); JS.append(ri)
    jz = np.concatenate(JS); OUT["EDGE_setups"] = nset
    table("EDGE_in_zone_vs_same_setup_outside", jz, np.concatenate(XS), np.concatenate(TS))
    json.dump(OUT, open(f"{H}/RESLICE.json", "w"), indent=1, default=str, ensure_ascii=False); log("done")


if __name__ == "__main__":
    main()
