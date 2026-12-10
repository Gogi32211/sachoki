"""MTF_PIVOT_V1 step 1 — the 1D and 1W swing-path events (app 🛤 definitions, backend/swing_path.py, ported to numba 1:1) on Book21
2004-01-02 … 2026-10-28, REAL and a shuffled-bar random-walk NULL (run_null.shuffle_series, seed 20261210).
User 2026-12-10 ("ki, daiwye am rigit"), plan in the chat: what happens on 4H / 1H / 15m and which signals sit on the pivot, beyond geometry.

Low side  (swing_path.path_events):  LL (run ≥ 1, conf = LL + 3) → HL1 (s1 = rally ≥ 4 ATR ∧ pullback < 50 %) → HL2 (s2 = H2 > H1 ∧ pb2 < 50 %)
High side (swing_path.top_path_events): HH (run ≥ 1) → LH1 (s1 = bounce < 55.4 % ∧ LH1 ≥ 1.714 ATR under HH) → LH2 (s2 = bounce2 < 56.1 % ∧ ≥ 23 bars)
Outcome HOLD (the law the 🛤 chip shows): low side — no low below the LL low in the 120 bars after the event's confirmation bar;
high side — no high above the HH. Geometry per event: leg size (ATR), retracement, distance of the conf close from the extreme (ATR),
run number of the LL / HH. Everything used is known at the confirmation bar.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/mtf_pivot_v1/events.py"""
import gc
import os
import sys
import time

import numpy as np
import pandas as pd
from numba import njit

H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_)
sys.path.insert(0, f"{RO}/ll_count_turn_v1"); sys.path.insert(0, f"{RO}/swing_laws_mtf"); sys.path.insert(0, f"{RO}/protocol_v2")
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
HZ = 120
T_B1, T_BELOW, T_B2, T_BARS = 0.554, 1.714, 0.561, 23
COLS = ["typ", "si", "ref", "piv", "conf", "leg0", "num", "s1", "s2", "size", "retr", "dist", "hold", "r1"]
LOWN = {0: "LL", 1: "HL1", 2: "HL2"}; HIGHN = {0: "HH", 1: "LH1", 2: "LH2"}


@njit(cache=False)
def wilder(h, l, c, starts, ends):
    atr = np.full(len(c), np.nan)
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        if e - s < 14:
            continue
        acc = 0.0
        for t in range(s, s + 14):
            pc = c[t - 1] if t > s else c[s]
            acc += max(h[t] - l[t], abs(h[t] - pc), abs(l[t] - pc))
        atr[s + 13] = acc / 14
        for t in range(s + 14, e):
            pc = c[t - 1]
            atr[t] = (atr[t - 1] * 13 + max(h[t] - l[t], abs(h[t] - pc), abs(l[t] - pc))) / 14
    return atr


@njit(cache=False)
def _hold_low(l, cb, e, lvl, hz):
    if cb + hz >= e:
        return -1.0
    for j in range(cb + 1, cb + hz + 1):
        if l[j] < lvl:
            return 0.0
    return 1.0


@njit(cache=False)
def _hold_high(h, cb, e, lvl, hz):
    if cb + hz >= e:
        return -1.0
    for j in range(cb + 1, cb + hz + 1):
        if h[j] > lvl:
            return 0.0
    return 1.0


@njit(cache=False)
def scan_low(h, l, c, atr, starts, ends, hz):
    E = np.full((len(h) // 4 + 10, 14), np.nan); k = 0
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        pl = -1.0; plb = -1; run = -1
        act = False; stage = 0; broken = False; ll = -1; low = 0.0; catr = 0.0; h1 = 0.0; q1 = -1; q1low = 0.0; s1 = 0; r1 = 0.0; num = 0
        for cb in range(s + 6, e):
            if act and stage >= 1 and not broken and l[cb] < low:
                broken = True
            i = cb - 3
            mn = l[i - 3]
            for j in range(i - 2, i + 4):
                if l[j] < mn:
                    mn = l[j]
            if l[i] != mn:
                continue
            p = l[i]
            if pl > 0:
                if p > pl:
                    run = 0
                    if act and not broken and stage < 2:
                        if stage == 0:
                            a = ll
                            if i - a < 2:
                                act = False
                            else:
                                kk = a + 1
                                for j in range(a + 1, i):
                                    if h[j] > h[kk]:
                                        kk = j
                                rally = h[kk] - low
                                pb = (h[kk] - p) / rally if rally > 0 else np.nan
                                s1 = 1 if (rally >= 4 * catr and pb < 0.5) else 0
                                stage = 1; h1 = h[kk]; q1 = i; q1low = p; r1 = rally / catr
                                E[k, 0] = 1; E[k, 1] = si; E[k, 2] = ll; E[k, 3] = i; E[k, 4] = cb; E[k, 5] = kk; E[k, 6] = num
                                E[k, 7] = s1; E[k, 8] = -1; E[k, 9] = rally / catr; E[k, 10] = pb; E[k, 11] = (c[cb] - low) / catr
                                E[k, 12] = _hold_low(l, cb, e, low, hz); E[k, 13] = r1; k += 1
                        else:
                            b = q1
                            if i - b < 2:
                                stage = 3
                            else:
                                kk = b + 1
                                for j in range(b + 1, i):
                                    if h[j] > h[kk]:
                                        kk = j
                                r2 = h[kk] - q1low
                                pb2 = (h[kk] - p) / r2 if r2 > 0 else np.nan
                                s2 = 1 if (h[kk] > h1 and pb2 < 0.5) else 0
                                stage = 2
                                E[k, 0] = 2; E[k, 1] = si; E[k, 2] = ll; E[k, 3] = i; E[k, 4] = cb; E[k, 5] = kk; E[k, 6] = num
                                E[k, 7] = s1; E[k, 8] = s2; E[k, 9] = r2 / catr; E[k, 10] = pb2; E[k, 11] = (c[cb] - low) / catr
                                E[k, 12] = _hold_low(l, cb, e, low, hz); E[k, 13] = r1; k += 1
                elif p < pl:
                    if run >= 0:
                        run += 1; mm = run
                    else:
                        mm = -1
                    if mm >= 1 and atr[i] == atr[i] and atr[i] > 0:
                        act = True; stage = 0; broken = False; ll = i; low = p; catr = atr[i]; num = mm
                        kk = plb
                        for j in range(plb, i + 1):
                            if h[j] > h[kk]:
                                kk = j
                        E[k, 0] = 0; E[k, 1] = si; E[k, 2] = i; E[k, 3] = i; E[k, 4] = cb; E[k, 5] = kk; E[k, 6] = mm
                        E[k, 7] = -1; E[k, 8] = -1; E[k, 9] = (h[kk] - p) / catr; E[k, 10] = np.nan; E[k, 11] = (c[cb] - p) / catr
                        E[k, 12] = _hold_low(l, cb, e, p, hz); E[k, 13] = np.nan; k += 1
                    else:
                        act = False
            pl = p; plb = i
    return E[:k]


@njit(cache=False)
def scan_high(h, l, c, atr, starts, ends, hz, tb1, tbelow, tb2, tbars):
    E = np.full((len(h) // 4 + 10, 14), np.nan); k = 0
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        ph = -1.0; phb = -1; pl = -1.0; run = -1
        act = False; stage = 0; broken = False; hh = -1; high = 0.0; catr = 0.0; q1 = -1; q1high = 0.0; s1 = 0; d1 = 0.0; num = 0
        for cb in range(s + 6, e):
            if act and stage >= 1 and not broken and h[cb] > high:
                broken = True
            i = cb - 3
            mx = h[i - 3]; mn = l[i - 3]
            for j in range(i - 2, i + 4):
                if h[j] > mx:
                    mx = h[j]
                if l[j] < mn:
                    mn = l[j]
            ish = h[i] == mx; isl = l[i] == mn
            if ish and isl and pl > 0:
                ph = h[i]; phb = i
            elif ish:
                p = h[i]
                if ph > 0:
                    if p > ph:
                        if run >= 0:
                            run += 1; mm = run
                        else:
                            mm = -1
                        if mm >= 1 and atr[i] == atr[i] and atr[i] > 0:
                            act = True; stage = 0; broken = False; hh = i; high = p; catr = atr[i]; num = mm
                            kk = phb
                            for j in range(phb, i + 1):
                                if l[j] < l[kk]:
                                    kk = j
                            E[k, 0] = 0; E[k, 1] = si; E[k, 2] = i; E[k, 3] = i; E[k, 4] = cb; E[k, 5] = kk; E[k, 6] = mm
                            E[k, 7] = -1; E[k, 8] = -1; E[k, 9] = (p - l[kk]) / catr; E[k, 10] = np.nan; E[k, 11] = (p - c[cb]) / catr
                            E[k, 12] = _hold_high(h, cb, e, p, hz); E[k, 13] = np.nan; k += 1
                        else:
                            act = False
                    elif p < ph:
                        run = 0
                        if act and not broken and stage < 2:
                            if stage == 0:
                                a = hh
                                if i - a < 2:
                                    act = False
                                else:
                                    kk = a + 1
                                    for j in range(a + 1, i):
                                        if l[j] < l[kk]:
                                            kk = j
                                    drop = high - l[kk]
                                    b1 = (p - l[kk]) / drop if drop > 0 else np.nan
                                    below = (high - p) / catr
                                    s1 = 1 if (b1 < tb1 and below >= tbelow) else 0
                                    stage = 1; q1 = i; q1high = p; d1 = drop / catr
                                    E[k, 0] = 1; E[k, 1] = si; E[k, 2] = hh; E[k, 3] = i; E[k, 4] = cb; E[k, 5] = kk; E[k, 6] = num
                                    E[k, 7] = s1; E[k, 8] = -1; E[k, 9] = d1; E[k, 10] = b1; E[k, 11] = (high - c[cb]) / catr
                                    E[k, 12] = _hold_high(h, cb, e, high, hz); E[k, 13] = d1; k += 1
                            else:
                                b = q1
                                if i - b < 2:
                                    stage = 3
                                else:
                                    kk = b + 1
                                    for j in range(b + 1, i):
                                        if l[j] < l[kk]:
                                            kk = j
                                    d2 = q1high - l[kk]
                                    b2 = (p - l[kk]) / d2 if d2 > 0 else np.nan
                                    s2 = 1 if (b2 < tb2 and (i - hh) >= tbars) else 0
                                    stage = 2
                                    E[k, 0] = 2; E[k, 1] = si; E[k, 2] = hh; E[k, 3] = i; E[k, 4] = cb; E[k, 5] = kk; E[k, 6] = num
                                    E[k, 7] = s1; E[k, 8] = s2; E[k, 9] = d2 / catr; E[k, 10] = b2; E[k, 11] = (high - c[cb]) / catr
                                    E[k, 12] = _hold_high(h, cb, e, high, hz); E[k, 13] = d1; k += 1
                ph = p; phb = i
            if isl:
                pl = l[i]
    return E[:k]


def frame(E, names, side):
    X = pd.DataFrame(E, columns=COLS)
    for col in ("typ", "si", "ref", "piv", "conf", "leg0", "num", "s1", "s2", "hold"):
        X[col] = X[col].astype(np.int64)
    X["side"] = side; X["ev"] = X.typ.map(names)
    return X


def events(h, l, c, starts, ends):
    atr = wilder(h, l, c, starts, ends)
    lo = frame(scan_low(h, l, c, atr, starts, ends, HZ), LOWN, "low")
    hi = frame(scan_high(h, l, c, atr, starts, ends, HZ, T_B1, T_BELOW, T_B2, T_BARS), HIGHN, "high")
    X = pd.concat([lo, hi], ignore_index=True)
    # refd = distance (ATR at conf) of the conf close from the extreme whose HOLD is measured (ref: the LL / HH itself, or the
    # earlier LL / HH for HL / LH) — the main geometric driver of HOLD; added 2026-12-10 after the audit (cells lacked it)
    cf = X.conf.to_numpy(np.int64); rf = X.ref.to_numpy(np.int64); hi_ = (X.side == "high").to_numpy()
    X["refd"] = np.where(hi_, h[rf] - c[cf], c[cf] - l[rf]) / np.maximum(atr[cf], 1e-12)
    return X


def weekly(tk, D, o, h, l, c, rows_ok):
    """weekly (W-FRI) bars per chain from daily arrays; per week: the last daily row, the daily rows of the week's low and high."""
    df = pd.DataFrame({"tk": tk, "w": pd.to_datetime(D).to_period("W-FRI").astype("int64"), "o": o, "h": h, "l": l, "c": c,
                       "r": np.arange(len(tk))})
    g = df.groupby(["tk", "w"], sort=True)
    W = g.agg(o=("o", "first"), h=("h", "max"), l=("l", "min"), c=("c", "last"), r_end=("r", "last")).reset_index()
    W["r_lo"] = df.loc[g.l.idxmin().to_numpy(), "r"].to_numpy(); W["r_hi"] = df.loc[g.h.idxmax().to_numpy(), "r"].to_numpy()
    tkw = W.tk.to_numpy(); sw = np.r_[0, np.flatnonzero(tkw[1:] != tkw[:-1]) + 1].astype(np.int64); ew = np.r_[sw[1:], len(tkw)].astype(np.int64)
    return W, sw, ew


def main():
    from book2 import Book21
    import run_null as RN
    bk = Book21(first="2004-01-02", last="2026-10-28")
    tk = bk.tk; D = bk.D
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], len(tk)].astype(np.int64)
    sym = bk.B["sym"].to_numpy() if "sym" in bk.B.columns else tk
    dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy()
    liq = bk.ok & (rk <= 500)
    o, h, l, c = (np.asarray(z, float) for z in (bk.o, bk.h, bk.l, bk.c)); v = bk.B.volume.to_numpy(float)
    A2 = np.asarray(bk.A2, float); R2 = np.asarray(bk.R2, float)
    log("Book21", len(tk), "rows,", len(starts), "series, liquid-500 rows", int(liq.sum()))
    o, h, l, c = (np.asarray(z, float) for z in (bk.o, bk.h, bk.l, bk.c))
    pd.DataFrame({"sym": sym, "tk": tk, "d": D, "liq": liq, "A2": A2, "R2": R2, "c": c, "h": h, "l": l}).to_parquet(f"{H_}/data/daily_ref.parquet", index=False)

    def daily_events(h_, l_, c_, tag):
        X = events(h_, l_, c_, starts, ends)
        X["liq"] = liq[X.conf.to_numpy()]
        X["sym"] = sym[X.conf.to_numpy()]; X["tk"] = tk[X.conf.to_numpy()]; X["d_conf"] = D[X.conf.to_numpy()]; X["d_piv"] = D[X.piv.to_numpy()]
        X["A2"] = A2[X.conf.to_numpy()]
        X = X[X.liq].reset_index(drop=True)
        X.to_parquet(f"{H_}/data/ev_1d_{tag}.parquet", index=False)
        log("1D", tag, len(X), "liquid events", X.groupby("ev").size().to_dict(), "| hold % (matured)",
            X[X.hold >= 0].groupby("ev").hold.mean().mul(100).round(1).to_dict())
        return X

    def weekly_events(o_, h_, l_, c_, tag):
        W, sw, ew = weekly(tk, D, o_, h_, l_, c_, None)
        X = events(W.h.to_numpy(float), W.l.to_numpy(float), W.c.to_numpy(float), sw, ew)
        for col in ("piv", "conf", "ref", "leg0"):
            X[f"{col}_dend"] = W.r_end.to_numpy()[X[col].to_numpy()]
        X["piv_dext"] = np.where(X.side == "low", W.r_lo.to_numpy()[X.piv.to_numpy()], W.r_hi.to_numpy()[X.piv.to_numpy()])
        cd = X.conf_dend.to_numpy()
        X["liq"] = liq[cd]; X["sym"] = sym[cd]; X["tk"] = tk[cd]; X["d_conf"] = D[cd]; X["d_piv"] = D[X.piv_dend.to_numpy()]; X["A2"] = A2[cd]
        X = X[X.liq].reset_index(drop=True)
        X.to_parquet(f"{H_}/data/ev_1w_{tag}.parquet", index=False)
        log("1W", tag, len(X), "liquid events", X.groupby("ev").size().to_dict(), "| hold % (matured)",
            X[X.hold >= 0].groupby("ev").hold.mean().mul(100).round(1).to_dict())

    daily_events(h, l, c, "real")
    weekly_events(o, h, l, c, "real")
    O, Hh, L, C, _ = RN.shuffle_series(o, h, l, c, v, starts, ends, 20261210)
    daily_events(Hh, L, C, "null")
    weekly_events(O, Hh, L, C, "null")
    log("done")


if __name__ == "__main__":
    main()
