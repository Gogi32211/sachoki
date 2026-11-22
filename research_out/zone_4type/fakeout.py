"""ZONE_FAKEOUT — DESCRIPTIVE, MINE 2004-12 only (user plan approved 2026-11-22). Zone-v2 exit (close beyond box ± 0.5 ATR) that closes back
inside the box within 5 bars = FAIL (UP: close ≤ HI; DOWN: close ≥ LO), stamped on the return row r. Opposite exit = close beyond the other
side ± 0.5 ATR within 20 bars after r. Entry next open after r, Book60 market-excess.
Bases: (a) same-direction exits NOT returned by the same lag, measured at b+lag; (b) all in-box active-zone rows; P(opposite) base = in-box rows' 20-bar break of the same side."""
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
    bk = Book21(first="2003-09-10", last="2026-10-28"); n = bk.n; c = bk.c; h = bk.h; l = bk.l; D = bk.D; idx = np.arange(n)
    M = bk.market_excess(); EL = bk.ok & np.isfinite(M); av = bk.B["avg_vol_20d"].to_numpy(float); v = np.nan_to_num(bk.B["volume"].to_numpy(float))
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos = idx - starts[sid]; eos = bk.ends_of; atr = bk.atrp
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, atr, starts, ends); Z0, ZB, ZL, ZLO, ZHI = map(np.asarray, (Z0, ZB, ZL, ZLO, ZHI))
    ZT = pd.read_parquet(f"{RO}/zone_accum_v1/data/zones_type.parquet"); assert (ZT.z0_d.to_numpy() == D[Z0]).all()
    # ---- zone type at Z0 (same as entry_z0.py)
    e200 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
    pc = np.r_[np.nan, c[:-1]]; pc[starts] = np.nan; red = c < pc; csv = np.r_[0, np.cumsum(v)]; csr = np.r_[0, np.cumsum(v * red)]
    s0 = Z0 - 19; dvs = (csr[Z0 + 1] - csr[s0]) / np.where(csv[Z0 + 1] - csv[s0] > 0, csv[Z0 + 1] - csv[s0], np.nan)
    ctx = np.where(pos[Z0] < 250, "NA", np.where((c[Z0] < e200[Z0]) & (ZT.offhi.to_numpy() >= 0.25), "DOWN", np.where((c[Z0] > e200[Z0]) & (ZT.r120.to_numpy() >= 0.20), "UP", "NEUTRAL")))
    yz = pd.Series(D[Z0]).str[:4]
    side = pd.Series(dvs).groupby(yz).transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=["DEMAND", "MIXED", "SUPPLY"])).astype(str).to_numpy()
    TT = {("DOWN", "DEMAND"): "ACC", ("DOWN", "SUPPLY"): "REDIST", ("UP", "DEMAND"): "REACC", ("UP", "SUPPLY"): "DIST"}
    ztype = np.array([TT.get((a, b), f"{a}_{b}") for a, b in zip(ctx, side)], object)
    # ---- cells
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[EL]):
        g_ = np.flatnonzero(EL & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band); WM = bk.in_window(idx, *MINE) & EL
    cell = lambda j: pd.Series(yrs[j]).str.cat([pd.Series(band[j]).astype(str), pd.Series(aq[j]).astype(str), pd.Series(dvq[j]).astype(str)], sep="_").to_numpy()
    mg = 0.5 * atr * c
    # ---- exits → fail / stay
    ex = np.flatnonzero((ZL != 0) & (ZB >= 0)); F = []; S = []
    for k in ex:
        b = ZB[k]; e = eos[b]; up = ZL[k] == 1; ret = -1
        for L in range(1, 6):
            r = b + L
            if r >= e:
                break
            back = c[r] <= ZHI[k] if up else c[r] >= ZLO[k]
            if back:
                ret = r; break
            S.append((k, r, L, int(ZL[k])))                    # still outside at lag L → stay-control row
        if ret >= 0:
            # opposite exit within 20 bars after r
            q = np.arange(ret + 1, min(ret + 21, e)); opp = bool((c[q] < ZLO[k] - mg[q]).any()) if up else bool((c[q] > ZHI[k] + mg[q]).any())
            same = bool((c[q] > ZHI[k] + mg[q]).any()) if up else bool((c[q] < ZLO[k] - mg[q]).any())
            F.append((k, ret, ret - b, int(ZL[k]), opp, same))
    F = pd.DataFrame(F, columns=["k", "r", "lag", "dir", "opp", "same"]); S = pd.DataFrame(S, columns=["k", "r", "lag", "dir"])
    F = F[WM[F.r.to_numpy()]].copy(); S = S[WM[S.r.to_numpy()]].copy()
    ex_m = ex[WM[ZB[ex]]]
    R = {"exits_MINE": {"UP": int((ZL[ex_m] == 1).sum()), "DOWN": int((ZL[ex_m] == -1).sum())},
         "fail_rate_pct": {"UP": r3(100 * (F.dir == 1).sum() / max((ZL[ex_m] == 1).sum(), 1)), "DOWN": r3(100 * (F.dir == -1).sum() / max((ZL[ex_m] == -1).sum(), 1))}}
    log("fails", F.dir.value_counts().to_dict(), R["fail_rate_pct"])
    # ---- base P(opposite): in-box active rows (MINE), 20-bar close beyond the low (for failed-UP comparison) / beyond the high
    act = np.flatnonzero((zid >= 0) & WM); zk = zid[act]
    inbox = (c[act] >= ZLO[zk]) & (c[act] <= ZHI[zk]); act = act[inbox]; zk = zk[inbox]
    act = act[::5]; zk = zk[::5]
    dn = np.zeros(len(act), bool); upb = np.zeros(len(act), bool)
    for kk in range(1, 21):
        q = act + kk; okq = q < eos[act]; qq = np.where(okq, q, 0)
        dn |= okq & (c[qq] < ZLO[zk] - mg[qq]); upb |= okq & (c[qq] > ZHI[zk] + mg[qq])
    R["base_inbox_20bar_break_pct"] = {"below_low": r3(dn.mean() * 100), "above_high": r3(upb.mean() * 100), "n_rows": int(len(act))}
    # ---- outcomes
    F["M"] = M[F.r.to_numpy()]; S["M"] = M[S.r.to_numpy()]; F["d"] = D[F.r.to_numpy()]; F["yr"] = F.d.str[:4]
    F["cell"] = cell(F.r.to_numpy()); S["cell"] = cell(S.r.to_numpy()); F["band"] = band[F.r.to_numpy()]; F["type"] = ztype[F.k.to_numpy()]
    Bx = pd.DataFrame({"M": M[act], "cell": cell(act)}).groupby("cell").M.mean()
    rows = []

    def summ(name, g, ref):
        if len(g) < 30:
            return
        x = (g.M - ref.loc[g.index]).to_numpy(); m = np.isfinite(x); x = x[m]; gg = g[m]; yd = pd.Series(x).groupby(gg.yr.to_numpy()).mean()
        rows.append({"arm": name, "n": int(len(gg)), "P_opp": r3(gg.opp.mean() * 100), "P_same_again": r3(gg.same.mean() * 100), "M": r3(gg.M.mean()), "x": r3(x.mean()), "x_med": r3(np.median(x)),
                     "lo95": r3(block_bound(x, gg.d.to_numpy(), 0.025, +1, nb=2000)), "hi95": r3(block_bound(x, gg.d.to_numpy(), 0.025, -1, nb=2000)), "yrs_pos": f"{int((yd > 0).sum())}/{len(yd)}"})

    for dname, dval in (("FAIL_DOWN(spring-like)", -1), ("FAIL_UP(upthrust-like)", 1)):
        G = F[F.dir == dval].copy()
        Sm = S[S.dir == dval]; cs = Sm.assign(c2=Sm.cell + "_" + Sm.lag.astype(str)).groupby("c2").M.mean()
        refA = (G.cell + "_" + G.lag.astype(str)).map(cs); refA.index = G.index; refB = G.cell.map(Bx); refB.index = G.index
        for base, ref in (("vs_stayed_out_same_lag", refA), ("vs_inbox_rows", refB)):
            summ(f"{dname} {base}", G, ref)
            for t in ("ACC", "REDIST", "REACC", "DIST"):
                summ(f"{dname} {base} | {t}", G[G.type == t], ref)
            for lo_, hi_ in ((1, 2), (3, 5)):
                summ(f"{dname} {base} | lag {lo_}-{hi_}", G[(G.lag >= lo_) & (G.lag <= hi_)], ref)
            for b_, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
                summ(f"{dname} {base} | band {bn}", G[G.band == b_], ref)
            summ(f"{dname} {base} | opposite exit happened (POST-HOC, not knowable at r)", G[G.opp], ref)
    R["table"] = rows
    ftest = {"FAIL_UP_P_down_vs_base_pp": r3(F[F.dir == 1].opp.mean() * 100 - R["base_inbox_20bar_break_pct"]["below_low"]),
             "FAIL_DOWN_P_up_vs_base_pp": r3(F[F.dir == -1].opp.mean() * 100 - R["base_inbox_20bar_break_pct"]["above_high"])}
    R["first_test"] = ftest
    json.dump(R, open(f"{H}/FAKEOUT_MINE.json", "w"), indent=1, default=str)
    print(json.dumps({k: v for k, v in R.items() if k != "table"}, indent=1))
    for r in rows:
        print(r)


if __name__ == "__main__":
    main()
