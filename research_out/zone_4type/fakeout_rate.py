"""ZONE_FAKEOUT_RATE — DESCRIPTIVE, structure only (no returns read). User 2026-11-22: "fake breakout ramdeni procentia xolme?"
Zone-v2 exit (close beyond box ± 0.5 ATR). RETURN = first close back inside the box (UP: c ≤ HI, DOWN: c ≥ LO) within k bars.
FULL FAKEOUT = return ≤ 5 bars AND then an opposite exit (close beyond the other side ± 0.5 ATR) ≤ 20 bars after the return.
Right-edge: exits whose b + 25 bars run past the series end are dropped. All years 2004-2026, eras reported."""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/zone_1m_anatomy")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
from spring_zone import zones_v2  # noqa: E402


def main():
    bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; c = bk.c; h = bk.h; l = bk.l; D = bk.D
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); eos = bk.ends_of; atr = bk.atrp
    av = bk.B["avg_vol_20d"].to_numpy(float); v = np.nan_to_num(bk.B["volume"].to_numpy(float)); avp = np.r_[np.nan, av[:-1]]; avp[starts] = np.nan
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, atr, starts, ends); Z0, ZB, ZL, ZLO, ZHI = map(np.asarray, (Z0, ZB, ZL, ZLO, ZHI))
    ZT = pd.read_parquet(f"{RO}/zone_accum_v1/data/zones_type.parquet"); assert (ZT.z0_d.to_numpy() == D[Z0]).all()
    mg = 0.5 * atr * c; band = np.asarray(bk.band)
    ex = np.flatnonzero((ZL != 0) & (ZB >= 0)); ex = ex[bk.ok[ZB[ex]] & (ZB[ex] + 25 < eos[ZB[ex]]) & (pd.Series(D[ZB[ex]]).str[:4].astype(int).to_numpy() >= 2004)]
    rows = []
    for k in ex:
        b = ZB[k]; up = ZL[k] == 1; q = np.arange(b + 1, b + 21)
        back = (c[q] <= ZHI[k]) if up else (c[q] >= ZLO[k]); lag = int(np.argmax(back)) + 1 if back.any() else 99
        opp = False
        if lag <= 5:
            r = b + lag; qq = np.arange(r + 1, min(r + 21, eos[b]))
            opp = bool((c[qq] < ZLO[k] - mg[qq]).any()) if up else bool((c[qq] > ZHI[k] + mg[qq]).any())
        ext = ((c[b] - ZHI[k]) if up else (ZLO[k] - c[b])) / (atr[b] * c[b])
        rows.append((k, b, int(ZL[k]), lag, opp, ext, v[b] / avp[b] if avp[b] > 0 else np.nan))
    E = pd.DataFrame(rows, columns=["k", "b", "dir", "lag", "opp", "ext_atr", "vrel"])
    E["yr"] = pd.Series(D[E.b]).str[:4].astype(int).to_numpy(); E["era"] = pd.cut(E.yr, [2003, 2012, 2021, 2026], labels=["2004-12", "2013-21", "2022-26"]).astype(str)
    E["band"] = pd.Series(band[E.b]).map({0: "<21", 1: "21-89", 2: ">=89"}).to_numpy(); E["type"] = ZT.TYPE.to_numpy()[E.k]
    E["vol"] = pd.cut(E.vrel, [-1, 1.0, 1.5, 2.5, 1e9], labels=["<1x", "1-1.5x", "1.5-2.5x", ">=2.5x"]).astype(str)
    E["extq"] = pd.cut(E.ext_atr, [-1, 0.75, 1.0, 1.5, 1e9], labels=["0.5-0.75ATR", "0.75-1", "1-1.5", ">=1.5"]).astype(str)
    E["dirn"] = np.where(E.dir == 1, "UP", "DOWN")

    def summ(g):
        d = {"n": int(len(g))}
        for kk in (1, 2, 3, 5, 10, 20):
            d[f"ret<={kk}"] = round(100 * (g.lag <= kk).mean(), 1)
        d["FULL_fake"] = round(100 * (g.opp).mean(), 1); d["opp|ret5"] = round(100 * g.opp.sum() / max((g.lag <= 5).sum(), 1), 1)
        return d
    R = {}
    for col in ("dirn", "era", "band", "type", "vol", "extq"):
        R[col] = {f"{dn}|{key}": summ(g) for (dn, key), g in E.groupby(["dirn", col]) if len(g) >= 200} if col != "dirn" else {dn: summ(g) for dn, g in E.groupby("dirn")}
    R["yearly_ret5"] = {dn: g.groupby("yr").apply(lambda x: round(100 * (x.lag <= 5).mean(), 1)).to_dict() for dn, g in E.groupby("dirn")}
    R["yearly_full"] = {dn: g.groupby("yr").apply(lambda x: round(100 * x.opp.mean(), 1)).to_dict() for dn, g in E.groupby("dirn")}
    json.dump(R, open(f"{H}/FAKEOUT_RATE.json", "w"), indent=1, default=str)
    for kk, vv in R.items():
        print("==", kk); [print(f"  {a:28s}", b) for a, b in vv.items()]


if __name__ == "__main__":
    main()
