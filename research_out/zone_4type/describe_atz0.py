"""ZONE_4TYPE — DESCRIPTIVE, MINE 2004-12 ONLY (VERIFY / HOLDOUT outcomes never computed here). User plan approved 2026-11-22.
Zone types: context before the zone (DOWN: close<EMA200 & ≥25 % off 250-bar high | UP: close>EMA200 & 120-bar ret ≥ +20 % | NEUTRAL | NA)
× inside-zone volume side (down-candle volume share tercile within year: DEMAND low / MIXED / SUPPLY high).
ACC = DOWN+DEMAND · REDIST = DOWN+SUPPLY · REACC = UP+DEMAND · DIST = UP+SUPPLY."""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/zone_1m_anatomy")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound  # noqa: E402
from spring_zone import zones_v2  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
MINE = ("2004-01-02", "2012-12-31")


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    bk = Book21(first="2003-09-10", last="2026-10-28"); n = bk.n; c = bk.c; h = bk.h; l = bk.l; o = bk.o; D = bk.D; idx = np.arange(n)
    M = bk.market_excess(); EL = bk.ok & np.isfinite(M); av = bk.B["avg_vol_20d"].to_numpy(float); v = np.nan_to_num(bk.B["volume"].to_numpy(float))
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos = idx - starts[sid]; ends_of = bk.ends_of
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, bk.atrp, starts, ends); Z0, ZB, ZL = map(np.asarray, (Z0, ZB, ZL))
    ZT = pd.read_parquet(f"{RO}/zone_accum_v1/data/zones_type.parquet"); assert (ZT.z0_d.to_numpy() == D[Z0]).all()
    e200 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
    pc = np.r_[np.nan, c[:-1]]; pc[starts] = np.nan; red = c < pc
    avp = np.r_[np.nan, av[:-1]]; avp[starts] = np.nan; hv = v >= 1.5 * avp
    csv = np.r_[0, np.cumsum(v)]; csr = np.r_[0, np.cumsum(v * red)]; chv = np.r_[0, np.cumsum(hv)]; chvr = np.r_[0, np.cumsum(hv & red)]
    # event row: break row for exits, last zone row for timeouts
    ev = np.where(ZB >= 0, ZB, np.minimum(Z0 + 120, ends[sid[Z0]]) - 1); s0 = Z0 - 19; zend = np.where(ZB >= 0, ZB, ev + 1); zend = Z0 + 1  # CAUSAL-AT-Z0 variant: box bars s0..Z0 only
    dvs = (csr[zend] - csr[s0]) / np.where(csv[zend] - csv[s0] > 0, csv[zend] - csv[s0], np.nan)
    nhv = chv[zend] - chv[s0]; hvr = np.where(nhv > 0, (chvr[zend] - chvr[s0]) / np.maximum(nhv, 1), np.nan)
    z = Z0; ok250 = pos[z] >= 250
    ctx = np.where(~ok250, "NA", np.where((c[z] < e200[z]) & (ZT.offhi.to_numpy() >= 0.25), "DOWN", np.where((c[z] > e200[z]) & (ZT.r120.to_numpy() >= 0.20), "UP", "NEUTRAL")))
    inM = bk.in_window(ev, *MINE) & EL[ev]
    Z = pd.DataFrame({"k": np.arange(len(Z0)), "ev": ev, "ZL": ZL, "ctx": ctx, "dvs": dvs, "hvr": hvr, "old": ZT.TYPE.to_numpy(), "L": zend - s0})[inM].copy()
    Z["yr"] = pd.Series(D[Z.ev.to_numpy()]).str[:4].to_numpy()
    Z["side"] = Z.groupby("yr").dvs.transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=["DEMAND", "MIXED", "SUPPLY"]))
    Z["side"] = Z.side.astype(str)
    T = {("DOWN", "DEMAND"): "ACC", ("DOWN", "SUPPLY"): "REDIST", ("UP", "DEMAND"): "REACC", ("UP", "SUPPLY"): "DIST"}
    Z["type"] = [T.get((a, b), f"{a}_{b}") for a, b in zip(Z.ctx, Z.side)]
    Z["acc_strict"] = (Z.old == "ACC") & (Z.side == "DEMAND")
    j = Z.ev.to_numpy(); yrs = Z.yr.to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs):
        g_ = np.flatnonzero(EL & (pd.Series(D).str[:4].to_numpy() == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    Lt = np.searchsorted(np.quantile(Z.L, [1 / 3, 2 / 3]), Z.L.to_numpy(), side="right")
    Z["cell"] = pd.Series(yrs).str.cat([pd.Series(np.asarray(bk.band)[j]).astype(str), pd.Series(np.asarray(bk.aq(j))).astype(str), pd.Series(dvq[j]).astype(str), pd.Series(Lt).astype(str)], sep="_").to_numpy()
    Z["band"] = np.asarray(bk.band)[j]; Z["M"] = M[j]; Z["d"] = D[j]
    ru = np.full(len(j), np.nan); dd_ = np.full(len(j), np.nan)
    for i, t in enumerate(j):
        e_ = min(t + 61, ends_of[t])
        if t + 1 < e_:
            ru[i] = (h[t + 1:e_].max() / o[t + 1] - 1) * 100; dd_[i] = (l[t + 1:e_].min() / o[t + 1] - 1) * 100
    Z["runup60"] = ru; Z["dd60"] = dd_
    Z["down"] = (Z.ZL == -1).astype(float); Z["up"] = (Z.ZL == 1).astype(float); Z["tout"] = (Z.ZL == 0).astype(float)
    for f in ("down", "up"):
        Z[f"{f}_adj"] = Z[f] - Z.groupby("cell")[f].transform("mean")
    for lab in (1, -1):
        m = Z.ZL == lab; Z.loc[m, "x"] = Z.M[m] - Z[m].groupby("cell").M.transform("mean")
    log("MINE zones", len(Z), Z.type.value_counts().to_dict())
    R = {"n_zones_MINE": int(len(Z)), "types": Z.type.value_counts().to_dict()}
    rows = []
    order = ["ACC", "REDIST", "REACC", "DIST", "DOWN_MIXED", "UP_MIXED", "NEUTRAL_DEMAND", "NEUTRAL_MIXED", "NEUTRAL_SUPPLY", "NA_DEMAND", "NA_MIXED", "NA_SUPPLY"]
    for t in order + ["ACC_strict(old≥40%,60b)+DEMAND", "ALL"]:
        g = Z[Z.acc_strict] if t.startswith("ACC_strict") else (Z if t == "ALL" else Z[Z.type == t])
        if len(g) < 30:
            continue
        r = {"type": t, "n": int(len(g)), "P_up": r3(g.up.mean() * 100), "P_down": r3(g.down.mean() * 100), "P_timeout": r3(g.tout.mean() * 100),
             "up_adj_pp": r3(g.up_adj.mean() * 100), "down_adj_pp": r3(g.down_adj.mean() * 100)}
        for lab, nm in ((1, "UPx"), (-1, "DNx")):
            q = g[g.ZL == lab]
            if len(q) >= 30:
                r.update({f"{nm}_n": int(len(q)), f"{nm}_M": r3(q.M.mean()), f"{nm}_x": r3(q.x.mean()), f"{nm}_x_med": r3(q.x.median()),
                          f"{nm}_lo95": r3(block_bound(q.x.to_numpy(), q.d.to_numpy(), 0.025, +1, nb=2000)), f"{nm}_hi95": r3(block_bound(q.x.to_numpy(), q.d.to_numpy(), 0.025, -1, nb=2000)),
                          f"{nm}_runup_med": r3(q.runup60.median()), f"{nm}_dd_med": r3(q.dd60.median()), f"{nm}_P30": r3((q.runup60 >= 30).mean() * 100),
                          f"{nm}_yrs_pos": f"{int((q.groupby('yr').x.mean() > 0).sum())}/{q.yr.nunique()}"})
                for b, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
                    qb = q[q.band == b]; r[f"{nm}_x_{bn}"] = (r3(qb.x.mean()), int(len(qb)))
        rows.append(r)
    R["table"] = rows
    P = {r["type"]: r for r in rows}
    R["first_test"] = {"DIST_minus_REACC_P_down_pp": r3(P["DIST"]["P_down"] - P["REACC"]["P_down"]), "REDIST_minus_ACC_P_down_pp": r3(P["REDIST"]["P_down"] - P["ACC"]["P_down"]),
                       "DIST_minus_REACC_down_adj_pp": r3(P["DIST"]["down_adj_pp"] - P["REACC"]["down_adj_pp"]), "REDIST_minus_ACC_down_adj_pp": r3(P["REDIST"]["down_adj_pp"] - P["ACC"]["down_adj_pp"]),
                       "threshold_pp": 5}
    # robustness: high-volume-bar red share instead of volume share
    Z["side2"] = np.where(Z.hvr.isna(), "NOHV", np.where(Z.hvr <= 1 / 3, "DEMAND", np.where(Z.hvr >= 2 / 3, "SUPPLY", "MIXED")))
    rob = {}
    for cx in ("DOWN", "UP"):
        for sd in ("DEMAND", "SUPPLY", "MIXED", "NOHV"):
            g = Z[(Z.ctx == cx) & (Z.side2 == sd)]
            if len(g) < 30:
                continue
            q = g[g.ZL == 1]; qd = g[g.ZL == -1]
            rob[f"{cx}_{sd}"] = {"n": int(len(g)), "P_down": r3(g.down.mean() * 100), "down_adj_pp": r3(g.down_adj.mean() * 100), "UPx_x": r3(q.x.mean()), "UPx_n": int(len(q)),
                                 "DNx_x": r3(qd.x.mean()), "DNx_n": int(len(qd))}
    R["robust_highvol_red_share"] = rob
    json.dump(R, open(f"{H}/ZONE_4TYPE_MINE_atZ0.json", "w"), indent=1, default=str)
    pd.set_option("display.width", 250); pd.set_option("display.max_columns", 40)
    print(pd.DataFrame(rows).set_index("type").T.to_string()); print("FIRST TEST", R["first_test"]); print("ROBUST", json.dumps(rob, indent=0))


if __name__ == "__main__":
    main()
