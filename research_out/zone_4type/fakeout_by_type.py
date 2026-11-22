"""ZONE_FAKEOUT_BY_TYPE — DESCRIPTIVE, structure only (no returns). User 2026-11-22: "zonis 4 variantidan romelshi rogor iqceva fake breiqauti orive mxares".
4 types exactly as fakeout.py / entry_z0.py (context at Z0 × down-candle volume share of the 20 bars to Z0, tercile within year):
ACC = DOWN ctx + DEMAND · REDIST = DOWN + SUPPLY · REACC = UP + DEMAND · DIST = UP + SUPPLY; the rest shown as reference.
Exit = close beyond box ± 0.5 ATR; RETURN = close back inside ≤ k bars; after a return ≤ 5: SAME = exit again same side ≤ 20 bars,
OPP = opposite exit ≤ 20 bars (first of the two decides FIRST), MID = close reaches the box middle ≤ 10 bars. 2004-2026, right-edge censored."""
import json, os, sys
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/zone_1m_anatomy")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
from spring_zone import zones_v2  # noqa: E402


def main():
    bk = Book21(first="2003-09-10", last="2026-10-28"); n = bk.n; c = bk.c; h = bk.h; l = bk.l; D = bk.D; idx = np.arange(n)
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos = idx - starts[sid]; eos = bk.ends_of; atr = bk.atrp; v = np.nan_to_num(bk.B["volume"].to_numpy(float))
    av = bk.B["avg_vol_20d"].to_numpy(float); avp = np.r_[np.nan, av[:-1]]; avp[starts] = np.nan
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, atr, starts, ends); Z0, ZB, ZL, ZLO, ZHI = map(np.asarray, (Z0, ZB, ZL, ZLO, ZHI))
    ZT = pd.read_parquet(f"{RO}/zone_accum_v1/data/zones_type.parquet"); assert (ZT.z0_d.to_numpy() == D[Z0]).all()
    e200 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
    pc = np.r_[np.nan, c[:-1]]; pc[starts] = np.nan; red = c < pc; csv = np.r_[0, np.cumsum(v)]; csr = np.r_[0, np.cumsum(v * red)]
    s0 = Z0 - 19; dvs = (csr[Z0 + 1] - csr[s0]) / np.where(csv[Z0 + 1] - csv[s0] > 0, csv[Z0 + 1] - csv[s0], np.nan)
    ctx = np.where(pos[Z0] < 250, "NA", np.where((c[Z0] < e200[Z0]) & (ZT.offhi.to_numpy() >= 0.25), "DOWN", np.where((c[Z0] > e200[Z0]) & (ZT.r120.to_numpy() >= 0.20), "UP", "NEUTRAL")))
    yz = pd.Series(D[Z0]).str[:4]
    side = pd.Series(dvs).groupby(yz).transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=["DEMAND", "MIXED", "SUPPLY"])).astype(str).to_numpy()
    TT = {("DOWN", "DEMAND"): "ACC", ("DOWN", "SUPPLY"): "REDIST", ("UP", "DEMAND"): "REACC", ("UP", "SUPPLY"): "DIST"}
    ztype = np.array([TT.get((a, b), f"{a}_{b}") for a, b in zip(ctx, side)], object)
    mg = 0.5 * atr * c
    ex = np.flatnonzero((ZL != 0) & (ZB >= 0)); ex = ex[bk.ok[ZB[ex]] & (ZB[ex] + 45 < eos[ZB[ex]]) & (pd.Series(D[ZB[ex]]).str[:4].astype(int).to_numpy() >= 2004)]
    rows = []
    for k in ex:
        b = ZB[k]; up = ZL[k] == 1; q = np.arange(b + 1, b + 21)
        back = (c[q] <= ZHI[k]) if up else (c[q] >= ZLO[k]); lag = int(np.argmax(back)) + 1 if back.any() else 99
        same = opp = mid = False; first = ""
        if lag <= 5:
            r = b + lag; qq = np.arange(r + 1, r + 21)
            o_ = (c[qq] < ZLO[k] - mg[qq]) if up else (c[qq] > ZHI[k] + mg[qq]); s_ = (c[qq] > ZHI[k] + mg[qq]) if up else (c[qq] < ZLO[k] - mg[qq])
            opp, same = bool(o_.any()), bool(s_.any())
            first = "" if not (opp or same) else ("OPP" if (opp and (not same or np.argmax(o_) < np.argmax(s_))) else "SAME")
            m = 0.5 * (ZLO[k] + ZHI[k]); q10 = np.arange(r, r + 10); mid = bool(((c[q10] <= m) if up else (c[q10] >= m)).any())
        ext = ((c[b] - ZHI[k]) if up else (ZLO[k] - c[b])) / (atr[b] * c[b])
        rows.append((k, b, "UP" if up else "DOWN", lag, same, opp, first, mid, ext, v[b] / avp[b] if avp[b] > 0 else np.nan))
    E = pd.DataFrame(rows, columns=["k", "b", "dir", "lag", "same", "opp", "first", "mid", "ext", "vrel"]); E["type"] = ztype[E.k]
    E["yr"] = pd.Series(D[E.b]).str[:4].astype(int).to_numpy(); E["era"] = np.where(E.yr <= 2012, "2004-12", np.where(E.yr <= 2021, "2013-21", "2022-26"))
    E["strong"] = np.where((E.ext >= 1.0) & (E.vrel >= 1.5), "strong", np.where((E.ext < 0.75) & (E.vrel < 1.5), "weak", "mid"))

    def summ(g):
        f = g[g.lag <= 5]; nf = max(len(f), 1)
        return {"n": int(len(g)), "ret<=2": round(100 * (g.lag <= 2).mean(), 1), "ret<=5": round(100 * (g.lag <= 5).mean(), 1), "ret<=20": round(100 * (g.lag <= 20).mean(), 1),
                "FULL_fake%": round(100 * g.opp.mean(), 1), "after_ret: same%": round(100 * f.same.sum() / nf, 1), "opp%": round(100 * f.opp.sum() / nf, 1),
                "first_opp%": round(100 * (f["first"] == "OPP").sum() / nf, 1), "neither%": round(100 * (f["first"] == "").sum() / nf, 1), "mid%": round(100 * f.mid.sum() / nf, 1)}
    order = ["ACC", "REDIST", "REACC", "DIST"]
    R = {"main": {}, "strength": {}, "era": {}, "reference_other": {}}
    for d in ("UP", "DOWN"):
        for t in order:
            g = E[(E.dir == d) & (E.type == t)]; R["main"][f"{d}|{t}"] = summ(g)
            for s_ in ("weak", "mid", "strong"):
                gg = g[g.strong == s_]
                if len(gg) >= 150:
                    R["strength"][f"{d}|{t}|{s_}"] = summ(gg)
            for e_ in ("2004-12", "2013-21", "2022-26"):
                gg = g[g.era == e_]; R["era"][f"{d}|{t}|{e_}"] = {k_: summ(gg)[k_] for k_ in ("n", "ret<=5", "FULL_fake%", "after_ret: same%", "opp%")}
        for t in sorted(set(E.type) - set(order)):
            g = E[(E.dir == d) & (E.type == t)]
            if len(g) >= 500:
                R["reference_other"][f"{d}|{t}"] = summ(g)
        R["main"][f"{d}|ALL"] = summ(E[E.dir == d])
    json.dump(R, open(f"{H}/FAKEOUT_BY_TYPE.json", "w"), indent=1)
    for kk, vv in R.items():
        print("==", kk); [print(f"  {a:26s}", b) for a, b in vv.items()]


if __name__ == "__main__":
    main()
