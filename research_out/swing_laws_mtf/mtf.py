"""SWING_LAWS_MTF phase 3 — laws ACROSS timeframes (descriptive).
 (1) CONTEXT: higher-TF structure state, known before the lower-TF leg starts (weekly state of the last completed week for a daily leg;
     daily state of the previous trading day for a 4h / 1h leg) → the lower-TF leg's retracement and whether its start holds 120 bars.
 (2) NESTING: how many 1h pivots a daily leg contains, by the daily leg's size.
 (3) LOWER-TF STATE AT THE DAILY PULLBACK LOW: the 1h structure state at the end of the day of the daily C (the pullback low / high) →
     the daily start-holds and end-holds rates.
State = last confirmed high type × last confirmed low type: UP (HH+HL) · DOWN (LH+LL) · EXPAND (HH+LL) · CONTRACT (LH+HL).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/swing_laws_mtf/mtf.py"""
import gc
import json
import os
import sys
import time

import duckdb
import numpy as np
import pandas as pd
from numba import njit

H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_)
sys.path.insert(0, H_); sys.path.insert(0, f"{RO}/ll_count_turn_v1")
import laws as LW  # noqa: E402
import analyze as AN  # noqa: E402
import run_intraday as RI  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SN = {4: "UP", 8: "DOWN", 5: "EXPAND", 7: "CONTRACT"}
ERAS = AN.ERAS


@njit(cache=False)
def bar_states(S, P, SD, T, starts, ends, n):
    st = np.zeros(n, np.int8); ptr = 0; m = len(S)
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]; lastH = 0; lastL = 0
        while ptr < m and S[ptr] < si:
            ptr += 1
        for t in range(s, e):
            while ptr < m and S[ptr] == si and P[ptr] + 3 <= t:
                if SD[ptr] == 1 and (T[ptr] == 1 or T[ptr] == 2):
                    lastH = T[ptr]
                if SD[ptr] == -1 and (T[ptr] == 4 or T[ptr] == 5):
                    lastL = T[ptr]
                ptr += 1
            hcode = 1 if lastH == 1 else (2 if lastH == 2 else 0)
            lcode = 1 if lastL == 4 else (2 if lastL == 5 else 0)
            st[t] = hcode * 3 + lcode
    return st


def leg_table(A, tf):
    """legs + liquid/era masks of one TF (arrays dict as in analyze)."""
    o, h, l, c, v = (A[k] for k in ("o", "h", "l", "c", "v"))
    starts, ends = A["starts"], A["ends"]
    ends_of = np.repeat(ends, ends - starts)
    atr, ema = LW.atr_ema(h, l, c, starts, ends)
    S, P, SD, T, PR, RN = LW.pivots(h, l, starts, ends)
    st = bar_states(S, P, SD, T, starts, ends, len(c))
    ZS, ZP, ZD, ZR = LW.zigzag(S, P, SD, PR)
    Lg = LW.legs(o, h, l, c, v, atr, ends_of, ZS, ZP, ZD, ZR)
    a = Lg[:, 1].astype(np.int64)
    ok = A["liquid"][a] & (Lg[:, 13] >= 0)
    yr = A["year"][Lg[:, 3].astype(np.int64)]
    era = np.select([(yr >= x) & (yr <= y) for x, y in ERAS.values()], [0, 1, 2], -1)
    return {"Lg": Lg[ok], "era": era[ok], "S": S, "P": P, "SD": SD, "T": T, "st": st, "a": a[ok]}


def share(mask, base):
    n = int(base.sum())
    return None if n < 50 else round(float((mask & base).sum()) / n * 100, 1)


def context_table(Lg, era, ctx):
    out = {}
    for dname, dv in (("up", 1), ("down", -1)):
        m = Lg[:, 0] == dv; o = {}
        for code, nm in SN.items():
            b = m & (ctx == code)
            o[nm] = {"n": int(b.sum()), "share_%": round(float(b.sum()) / max(int(m.sum()), 1) * 100, 1),
                     "retr_median": AN.r1(np.nanmedian(Lg[b, 6]) * 100) if b.sum() else None,
                     "start_holds_%_by_era": [share(Lg[:, 13] == 1, b & (era == e)) for e in range(3)],
                     "end_holds_%_by_era": [share(Lg[:, 14] == 1, b & (era == e)) for e in range(3)],
                     "big_legs_≥4ATR_start_holds_%": share(Lg[:, 13] == 1, b & (Lg[:, 4] >= 4))}
        out[dname] = o
    return out


def main():
    R = {}
    # ── 1D × 1W
    import run as LLC
    bk = LLC.Book21(first="2004-01-02", last="2026-10-28")
    tk = bk.tk; D = bk.D; vol = bk.B.volume.to_numpy(float)
    dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy()
    liq = bk.ok & (rk <= 500)
    sym = bk.B["sym"].to_numpy() if "sym" in bk.B.columns else tk
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], len(tk)].astype(np.int64)
    A = {"o": bk.o.astype(float), "h": bk.h.astype(float), "l": bk.l.astype(float), "c": bk.c.astype(float), "v": vol,
         "year": pd.Series(D).str[:4].astype(np.int16).to_numpy(), "liquid": liq, "starts": starts, "ends": ends}
    d1 = leg_table(A, "1D")
    log("1D legs", len(d1["Lg"]))
    # weekly bars + states
    df = pd.DataFrame({"tk": tk, "d": pd.to_datetime(D), "o": A["o"], "h": A["h"], "l": A["l"], "c": A["c"], "v": vol, "liq": liq})
    df["w"] = df.d.dt.to_period("W-FRI").astype("int64")
    W = df.groupby(["tk", "w"], sort=True).agg(o=("o", "first"), h=("h", "max"), l=("l", "min"), c=("c", "last"), v=("v", "sum"),
                                               liq=("liq", "last"), d=("d", "last")).reset_index()
    del df; gc.collect()
    tkw = W.tk.to_numpy(); sw = np.r_[0, np.flatnonzero(tkw[1:] != tkw[:-1]) + 1].astype(np.int64); ew = np.r_[sw[1:], len(tkw)].astype(np.int64)
    Sw, Pw, SDw, Tw, PRw, RNw = LW.pivots(W.h.to_numpy(float), W.l.to_numpy(float), sw, ew)
    stw = bar_states(Sw, Pw, SDw, Tw, sw, ew, len(W))
    # weekly state of the last COMPLETED week before each daily leg start
    wk_key = pd.DataFrame({"tk": tkw, "wend": W.d.dt.strftime("%Y-%m-%d").to_numpy(), "st": stw})
    a = d1["a"]; leg_d = pd.DataFrame({"i": np.arange(len(a)), "tk": tk[a], "d": D[a]})
    ctx = np.zeros(len(a), np.int8)
    wk_g = dict(tuple(wk_key.groupby("tk")))
    for t_, g in leg_d.groupby("tk"):
        w = wk_g.get(t_)
        if w is None:
            continue
        pos = np.searchsorted(w.wend.to_numpy(), g.d.to_numpy(), side="left") - 1      # weeks ending strictly before the day
        okp = pos >= 0
        ctx[g.i.to_numpy()[okp]] = w.st.to_numpy()[pos[okp]]
    R["1D_legs_by_1W_state"] = context_table(d1["Lg"], d1["era"], ctx)
    R["1D_legs_by_own_1D_state"] = context_table(d1["Lg"], d1["era"], d1["st"][a])
    log("1D × 1W done")
    # daily state table for the intraday context and the 1h-at-daily-C mapping
    Di = pd.Series(D).str.replace("-", "").astype(np.int32).to_numpy()
    dstate = pd.DataFrame({"sym": sym, "d": Di, "st": bar_states(d1["S"], d1["P"], d1["SD"], d1["T"], starts, ends, len(tk))})
    dlegs = pd.DataFrame({"sym": sym[d1["a"]], "a_d": Di[d1["a"]], "b_d": Di[d1["Lg"][:, 2].astype(np.int64)], "c_d": Di[d1["Lg"][:, 3].astype(np.int64)],
                          "dir": d1["Lg"][:, 0], "size": d1["Lg"][:, 4], "bars": d1["Lg"][:, 5], "retr": d1["Lg"][:, 6],
                          "start_holds": d1["Lg"][:, 13], "end_holds": d1["Lg"][:, 14], "era": d1["era"]})
    del bk, A, d1, W; gc.collect()
    # ── intraday × daily
    for tf in ("4h", "1h"):
        ref, syms = RI.daily_reference()
        con = duckdb.connect(f"{RI.SRC}/hist_1d/intraday/hist_{tf}.duckdb", read_only=True)
        arrs = {k: [] for k in ("o", "h", "l", "c", "v", "year", "liquid")}; days = []; st_, en_, stick = [], [], []; n = 0
        refg = dict(tuple(ref.groupby("sym")))
        for s in syms:
            x = RI.load_sym(con, tf, s); r = refg.get(s)
            if x is None or r is None or len(x) < 200:
                continue
            last = x.groupby("d").close.last(); rc = r.set_index("d")
            f = (rc.close.reindex(last.index) / last).replace([np.inf, -np.inf], np.nan)
            x["f"] = x.d.map(f); x["liq"] = x.d.map(rc.liq).fillna(False).astype(bool)
            x = x[np.isfinite(x.f) & (x.f > 0)]
            if len(x) < 200:
                continue
            for col in ("open", "high", "low", "close"):
                x[col] = x[col] * x.f
            m = len(x)
            arrs["o"].append(x.open.to_numpy(float)); arrs["h"].append(x.high.to_numpy(float)); arrs["l"].append(x.low.to_numpy(float))
            arrs["c"].append(x.close.to_numpy(float)); arrs["v"].append((x.volume / x.f).to_numpy(float))
            arrs["year"].append(x.d.str[:4].astype(np.int16).to_numpy()); arrs["liquid"].append(x.liq.to_numpy(bool)); days.append(x.d.str.replace("-", "").astype(np.int32).to_numpy())
            st_.append(n); en_.append(n + m); stick.append(s); n += m
        con.close(); del ref, refg; gc.collect()
        A = {k: np.concatenate(v) for k, v in arrs.items()}; del arrs
        A["starts"] = np.array(st_, np.int64); A["ends"] = np.array(en_, np.int64)
        day = np.concatenate(days); del days
        symbar = np.repeat(np.array(stick), A["ends"] - A["starts"])
        it = leg_table(A, tf)
        log(tf, "legs", len(it["Lg"]), "bars", n)
        # daily state of the previous trading day at each intraday leg start
        a = it["a"]; q = pd.DataFrame({"i": np.arange(len(a)), "sym": symbar[a], "d": day[a]})
        ctx = np.zeros(len(a), np.int8); dg = dict(tuple(dstate.groupby("sym")))
        for s, g in q.groupby("sym"):
            w = dg.get(s)
            if w is None:
                continue
            pos = np.searchsorted(w.d.to_numpy(), g.d.to_numpy(), side="left") - 1
            okp = pos >= 0
            ctx[g.i.to_numpy()[okp]] = w.st.to_numpy()[pos[okp]]
        R[f"{tf.upper()}_legs_by_1D_state"] = context_table(it["Lg"], it["era"], ctx)
        R[f"{tf.upper()}_legs_by_own_state"] = context_table(it["Lg"], it["era"], it["st"][a])
        if tf == "1h":
            # nesting: 1h pivots inside each daily leg (A day … B day)
            piv_day = day[it["P"]]; piv_sym = symbar[it["P"]]
            pv = pd.DataFrame({"sym": piv_sym, "d": piv_day}).sort_values(["sym", "d"])
            pg = dict(tuple(pv.groupby("sym")))
            cnt = np.full(len(dlegs), -1)
            for s, g in dlegs.groupby("sym"):
                w = pg.get(s)
                if w is None:
                    continue
                dd = w.d.to_numpy()
                cnt[g.index.to_numpy()] = np.searchsorted(dd, g.b_d.to_numpy(), side="right") - np.searchsorted(dd, g.a_d.to_numpy(), side="left")
            ok = cnt >= 0
            sb = np.digitize(dlegs["size"].to_numpy(), AN.SIZE_BINS)
            R["nesting_1h_pivots_per_daily_leg"] = {lab: {"median": AN.r1(np.median(cnt[ok & (sb == i)])) if (ok & (sb == i)).sum() else None,
                                                          "p25_p75": [AN.r1(np.percentile(cnt[ok & (sb == i)], 25)), AN.r1(np.percentile(cnt[ok & (sb == i)], 75))] if (ok & (sb == i)).sum() else None,
                                                          "per_daily_bar": AN.r1(np.median(cnt[ok & (sb == i)] / np.maximum(dlegs["bars"].to_numpy()[ok & (sb == i)], 1)), 2) if (ok & (sb == i)).sum() else None}
                                                    for i, lab in enumerate(AN.SIZE_LAB)}
            # 1h state at the end of the daily C day → daily holds
            stbar = it["st"]
            lastbar = pd.DataFrame({"sym": symbar, "d": day, "st": stbar}).groupby(["sym", "d"]).st.last()
            key = pd.MultiIndex.from_arrays([dlegs.sym.to_numpy(), dlegs.c_d.to_numpy()])
            st_c = lastbar.reindex(key).to_numpy()
            dl = dlegs.assign(st1h=st_c)
            o = {}
            for dname, dv in (("up", 1), ("down", -1)):
                m = (dl.dir == dv) & dl.st1h.notna() & (dl.start_holds >= 0); oo = {}
                for code, nm in SN.items():
                    b = m & (dl.st1h == code)
                    oo[nm] = {"n": int(b.sum()), "share_%": round(float(b.sum()) / max(int(m.sum()), 1) * 100, 1),
                              "daily_start_holds_%_by_era": [share(dl.start_holds.to_numpy() == 1, (b & (dl.era == e)).to_numpy()) for e in range(3)],
                              "daily_end_holds_%_by_era": [share(dl.end_holds.to_numpy() == 1, (b & (dl.era == e)).to_numpy()) for e in range(3)]}
                o[dname] = oo
            R["daily_legs_by_1h_state_at_C_day_end"] = o
        del A, it, day, symbar; gc.collect()
        log(tf, "× 1D done")
    json.dump(R, open(f"{H_}/laws_MTF.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("done")


if __name__ == "__main__":
    main()
