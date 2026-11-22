"""ZONE_REACC_ANATOMY — DESCRIPTIVE, MINE 2004-12 only (user plan approved 2026-11-22 "ki, daiwye"). Store research_features/zone_pcross.
REACC = ztype at Z0 (zone_accum_v1 rule: close > EMA200, +20 % in 120 bars, ≤ 25 % off the 250-bar high).
Entries (Book21 M, next open, purged to 2012-12-31): E1 = after the UP exit bar b; E2 = after Z0 (zone known at Z0); E3 = after the first
retest bar r in b+1..b+10 with low ≤ box hi AND close > box hi (touch-and-hold of the box top).
Features (known at the entry): base_n = REACC zones (Z0) in the chain since the last close below EMA200 (this one included) · r120 ·
offhi (1 − close / 250-bar high) · box width / close · duration Z0→b (E1/E3) · zdvs tercile (DEMAND / MIXED / SUPPLY) · exit volume vrel.
Cells: year × $vol-q × ATR-q × band × box-width tercile × ret120 quintile (cross-section of the entry day) [+ SPY-relative ret60 sign for
the first test]. Residual base = the same entry type over ALL zone types (E1: all UP exits, E2: all zone starts, E3: all retests).
First test: E1 REACC − other UP exits (momentum-matched cells) liquid-500 < +0.19 → 'REACC = momentum' (internal tables still shown)."""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
ST = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross"; LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
LO, HI = "2004-01-02", "2012-12-31"; rng = np.random.default_rng(20261124)
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)


def main():
    bk = Book21(first=LO, last=HI, hist=LAKE); n = bk.n; D = bk.D; idx = np.arange(n); M = bk.market_excess(); c = bk.c; h = bk.h; l = bk.l
    av = bk.B["avg_vol_20d"].to_numpy(float); v = bk.B["volume"].to_numpy(float); tk = np.asarray(bk.tk); eos = bk.ends_of; atr = bk.atrp * c
    starts = np.asarray(bk.starts); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); pos = idx - starts[sid]
    avp = np.r_[np.nan, av[:-1]]; avp[starts] = np.nan
    e200 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
    below = np.where((c < e200) | (pos < 200), idx, -1).astype(float); below[below < 0] = np.nan
    lastbelow = pd.Series(below).groupby(sid).ffill().to_numpy()
    c120 = np.r_[np.full(120, np.nan), c[:-120]]; c120[pos < 120] = np.nan; R120 = c / c120 - 1
    c60 = np.r_[np.full(60, np.nan), c[:-60]]; c60[pos < 60] = np.nan; R60 = c / c60 - 1
    okr = bk.ok & np.isfinite(R120); rq = np.full(n, -1); rq[okr] = np.minimum((pd.Series(R120[okr]).groupby(D[okr]).rank(pct=True).to_numpy() * 5).astype(int), 4)
    ok6 = bk.ok & np.isfinite(R60); rel = np.full(n, -1); med = pd.Series(R60[ok6]).groupby(D[ok6]).median(); rel[ok6] = (R60[ok6] > pd.Series(D[ok6]).map(med).to_numpy()).astype(int)
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[bk.ok]):
        g_ = np.flatnonzero(bk.ok & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band); L500 = (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False).to_numpy() <= 500)
    Z = pd.read_parquet(f"{ST}/zones.parquet"); Z["z0"] = bk.rows_of("ticker", Z.tk.to_numpy(), Z.z0_d.to_numpy()); Z = Z[Z.z0 >= 0].copy()
    Z["zb"] = bk.rows_of("ticker", Z.tk.to_numpy(), Z.zb_d.astype(object).fillna("0000").astype(str).to_numpy())
    z0 = Z.z0.to_numpy()
    # base count: REACC zones since the last close below EMA200, per chain
    Z = Z.sort_values("z0"); Z["leg"] = lastbelow[Z.z0.to_numpy()]; Z["is_re"] = (Z.ztype == "REACC").astype(int)
    Z["base_n"] = Z.groupby([sid[Z.z0.to_numpy()], Z.leg.fillna(-1).to_numpy()]).is_re.cumsum()
    z0 = Z.z0.to_numpy(); w250 = np.array([h[max(z - 249, starts[sid[z]]):z + 1].max() for z in z0])
    Z["offhi"] = 1 - c[z0] / w250; Z["r120"] = R120[z0]; Z["bwp"] = (Z.zhi - Z.zlo) / c[z0]
    Z["dvs_t"] = Z.groupby(yrs[z0]).zdvs.transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=["DEMAND", "MIXED", "SUPPLY"])).astype(str).to_numpy()
    Z["bw_t"] = Z.groupby(yrs[z0]).bwp.transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=False)).to_numpy()
    log("zones", len(Z), Z.ztype.value_counts().to_dict())
    # ---- entries
    rows = []
    for zr in Z.itertuples():
        rows.append(("E2", zr.Index, zr.z0, None))
        if zr.zl == 1 and zr.zb >= 0:
            b = zr.zb; rows.append(("E1", zr.Index, b, b))
            for r in range(b + 1, min(b + 11, eos[b])):
                if l[r] <= zr.zhi and c[r] > zr.zhi:
                    rows.append(("E3", zr.Index, r, b)); break
    E = pd.DataFrame(rows, columns=["entry", "zi", "j", "b"]); E = E.join(Z[["ztype", "base_n", "offhi", "r120", "bwp", "dvs_t", "bw_t", "z0", "zhi", "zlo", "zl"]], on="zi")
    j = E.j.to_numpy(); E["M"] = np.where(bk.in_window(j, LO, HI) & bk.ok[j], M[j], np.nan); E = E[E.M.notna()].copy(); j = E.j.to_numpy()
    E["d"] = D[j]; E["yr"] = yrs[j]; E["tkr"] = tk[j]; E["l500"] = L500[j]; E["band"] = band[j]; E["raw"] = bk.R2[j]
    bb = E.b.fillna(-1).astype(int).to_numpy(); E["dur"] = np.where(bb >= 0, bb - E.z0.to_numpy(), np.nan)
    E["vrel"] = np.where(bb >= 0, v[np.maximum(bb, 0)] / avp[np.maximum(bb, 0)], np.nan)
    E["cell"] = E.entry + "_" + E.yr + "_" + pd.Series(dvq[j]).astype(str).to_numpy() + "_" + pd.Series(aq[j]).astype(str).to_numpy() + "_" + E.band.astype(str) + "_" + E.bw_t.astype(str) + "_q" + pd.Series(rq[j]).astype(str).to_numpy()
    E["cell_rel"] = E.cell + "_r" + pd.Series(rel[j]).astype(str).to_numpy()
    log("entries", E.entry.value_counts().to_dict())

    def boot(x, d):
        ud, di = np.unique(d, return_inverse=True); s_ = np.bincount(di, x); w_ = np.bincount(di).astype(float); I = rng.integers(0, len(ud), (500, len(ud)))
        bs = s_[I].sum(1) / w_[I].sum(1); return [round(float(np.percentile(bs, 2.5)), 2), round(float(np.percentile(bs, 97.5)), 2)]

    def row(x, nm):
        if len(x) < 50:
            return {"group": nm, "n": len(x)}
        yr = x.groupby("yr").r.mean(); o_ = np.argsort(-x.M.to_numpy())
        return {"group": nm, "n": len(x), "days": x.d.nunique(), "raw60": round(x.raw.mean(), 2), "raw_med": round(x.raw.median(), 2), "M": round(x.M.mean(), 3),
                "resid": round(x.r.mean(), 3), "ci": boot(x.r.to_numpy(), x.d.to_numpy()), "resid_med": round(x.r.median(), 2),
                "drop3": round(float(x.r.to_numpy()[o_[3:]].mean()), 3), "yrs+": f"{int((yr > 0).sum())}/{len(yr)}"}
    out = {"note": "descriptive MINE 2004-12", "first_test": {}, "tables": {}}
    pd.set_option("display.width", 230)
    for uni in ("liquid500", "all"):
        U = E[E.l500] if uni == "liquid500" else E
        U = U.assign(r=U.M - U.groupby("cell").M.transform("mean"), r_rel=U.M - U.groupby("cell_rel").M.transform("mean"))
        e1 = U[U.entry == "E1"]
        ft = {"REACC_vs_other_UP_exits_momentum_cells": round(float(e1[e1.ztype == "REACC"].r_rel.mean() - e1[e1.ztype != "REACC"].r_rel.mean()), 3),
              "REACC_resid_rel": round(float(e1[e1.ztype == "REACC"].r_rel.mean()), 3), "n_REACC_E1": int((e1.ztype == "REACC").sum())}
        if uni == "liquid500":
            ft["STOP_REACC_is_momentum"] = bool(ft["REACC_vs_other_UP_exits_momentum_cells"] < 0.19)
        out["first_test"][uni] = ft; print(f"\n##### {uni} first test", ft)
        R = {}
        for en in ("E1", "E2", "E3"):
            X = U[(U.entry == en)]; RX = X[X.ztype == "REACC"]
            rows_ = [row(X[X.ztype == t], f"{en} type {t}") for t in ("REACC", "ACC", "OTHER", "NA")]
            for k_, m_ in (("base 1", RX.base_n == 1), ("base 2", RX.base_n == 2), ("base 3+", RX.base_n >= 3)):
                rows_.append(row(RX[m_], f"{en} REACC {k_}"))
            for col, lab in (("r120", "prior advance r120"), ("offhi", "depth off high"), ("bwp", "box width"), ("dur", "duration"), ("vrel", "exit volume")):
                if RX[col].notna().sum() < 150:
                    continue
                q = pd.qcut(RX[col].rank(method="first"), 3, labels=["low", "mid", "high"])
                for lv in ("low", "mid", "high"):
                    rows_.append(row(RX[q == lv], f"{en} REACC {lab} {lv}"))
            for t_ in ("DEMAND", "MIXED", "SUPPLY"):
                rows_.append(row(RX[RX.dvs_t == t_], f"{en} REACC vol-side {t_}"))
            T = pd.DataFrame(rows_); R[en] = T.to_dict("records"); print(f"\n=== {uni} · {en}"); print(T.to_string(index=False))
        B = []
        for b_, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
            for en in ("E1", "E2", "E3"):
                X = U[(U.entry == en) & (U.ztype == "REACC") & (U.band == b_)]; B.append(row(X, f"{en} REACC band {bn}"))
        R["bands"] = pd.DataFrame(B).to_dict("records"); print(f"\n--- {uni} bands"); print(pd.DataFrame(B).to_string(index=False))
        out["tables"][uni] = R
    json.dump(out, open(f"{H}/ZONE_REACC_MINE.json", "w"), indent=1, default=str, ensure_ascii=False); log("done")


if __name__ == "__main__":
    main()
