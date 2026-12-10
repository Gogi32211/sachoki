"""FIB_SR_V1 — features (NO outcomes). User 2026-12-11 ("ki, daiwye"; both versions: retracement levels and dollar Fibonacci numbers).
H1 retracement touches: Williams k=5 swing high p (stamped on its confirmation bar cf = p + 5 — known), swing low = the lowest low between
   the last confirmed pivot low before p and p; swing ≥ 3 ATR. Levels L_r = High − r × (High − Low) for
   FIB {0.382, 0.5, 0.618, 0.786} and PLACEBO {0.33, 0.44, 0.56, 0.67, 0.72, 0.85}; a level is live if close[cf] > L_r; its first touch
   is the first bar t in cf+1 … cf+120 with low[t] ≤ L_r, before any high > High (swing replaced) — scanning stops after a low < Low.
H2 dollar touches: levels FIB$ {13, 21, 34, 55, 89, 144, 233, 377, 610}, ROUND$ (round numbers ≥ 5 % from any FIB$), ODD$ (non-round
   placebo); SUPPORT touch = low[t] ≤ P after ≥ 20 consecutive closes above P; RESISTANCE = high[t] ≥ P after ≥ 20 closes below.
   Kept only on bars at or after the chain's last split (Massive split record) → the adjusted price equals the price traded that day.
Both on REAL Book21 bars and on the shuffled-bar NULL (swing_laws_mtf/run_null.shuffle_series, seed 20261210; H1 only — test.py
re-creates the same shuffled bars from the seed).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/fib_sr_v1/features.py"""
import os, sys, time
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/swing_laws_mtf")
import logging; logging.disable(logging.WARNING)
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
RATIOS = np.array([0.33, 0.382, 0.44, 0.5, 0.56, 0.618, 0.67, 0.72, 0.786, 0.85])
IS_FIB = np.array([0, 1, 0, 1, 0, 1, 0, 0, 1, 0], np.int8)
FIB_D = [13, 21, 34, 55, 89, 144, 233, 377, 610]
ROUND_ALL = [10, 15, 20, 25, 30, 40, 50, 60, 70, 75, 80, 100, 120, 125, 150, 175, 200, 250, 300, 350, 400, 450, 500, 600, 700, 750, 800, 900, 1000]
ROUND_D = [p for p in ROUND_ALL if min(abs(p / f - 1) for f in FIB_D) >= 0.05]
ODD_D = [11.3, 17.7, 23.4, 27.9, 37.3, 46.1, 63.7, 77.9, 97.3, 113.7, 163.9, 191.3, 271.7, 323.9, 433.1, 517.3, 683.9]
K = 5


@njit(cache=False)
def wilder(h, l, c, starts, ends):
    atr = np.full(len(c), np.nan)
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        if e - s < 15: continue
        acc = 0.0
        for t in range(s + 1, s + 15):
            acc += max(h[t] - l[t], abs(h[t] - c[t - 1]), abs(l[t] - c[t - 1]))
        atr[s + 14] = acc / 14
        for t in range(s + 15, e):
            tr = max(h[t] - l[t], abs(h[t] - c[t - 1]), abs(l[t] - c[t - 1])); atr[t] = (atr[t - 1] * 13 + tr) / 14
    return atr


@njit(cache=False)
def h1_touches(h, l, c, atr, starts, ends, ratios):
    out_t = [0]; out_r = [0]; out_cf = [0]; out_hi = [0.0]; out_lo = [0.0]; out_sz = [0.0]          # typed seeds, dropped below
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        last_pl = -1
        for cf in range(s + 2 * K, e):
            p = cf - K
            # pivot low confirmed at cf
            if l[p] == np.min(l[p - K:p + K + 1]):
                last_pl = p
            if h[p] != np.max(h[p - K:p + K + 1]) or last_pl < 0 or last_pl >= p or not np.isfinite(atr[cf]):
                continue
            Hh = h[p]; Lo = np.min(l[last_pl:p + 1]); A = atr[cf]
            if Hh - Lo < 3 * A: continue
            live = np.zeros(len(ratios), np.bool_)
            for i in range(len(ratios)):
                live[i] = c[cf] > Hh - ratios[i] * (Hh - Lo)
            for t in range(cf + 1, min(cf + 121, e)):
                if h[t] > Hh: break
                for i in range(len(ratios)):
                    if live[i]:
                        L = Hh - ratios[i] * (Hh - Lo)
                        if l[t] <= L:
                            out_t.append(t); out_r.append(i); out_cf.append(cf); out_hi.append(Hh); out_lo.append(Lo); out_sz.append((Hh - Lo) / A)
                            live[i] = False
                if l[t] < Lo: break
    return (np.array(out_t)[1:], np.array(out_r)[1:], np.array(out_cf)[1:], np.array(out_hi)[1:], np.array(out_lo)[1:], np.array(out_sz)[1:])


@njit(cache=False)
def h2_touches(h, l, c, starts, ends, levels):
    out_t = [0]; out_i = [0]; out_s = [0]
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        for i in range(len(levels)):
            P = levels[i]; above = 0; below = 0
            for t in range(s, e):
                if above >= 20 and l[t] <= P:
                    out_t.append(t); out_i.append(i); out_s.append(1); above = 0
                elif below >= 20 and h[t] >= P:
                    out_t.append(t); out_i.append(i); out_s.append(-1); below = 0
                if c[t] > P: above += 1; below = 0
                elif c[t] < P: below += 1; above = 0
                else: above = 0; below = 0
    return np.array(out_t)[1:], np.array(out_i)[1:], np.array(out_s)[1:]


def main():
    from book2 import Book21
    import run_null as RN
    bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
    o, h, l, c = (np.asarray(z, float) for z in (bk.o, bk.h, bk.l, bk.c)); v = bk.B.volume.to_numpy(float)
    dv = c * bk.B.avg_vol_20d.to_numpy(float)
    L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
    os.makedirs(f"{H}/data", exist_ok=True)
    for tag in ("real", "null"):
        if tag == "null":
            o2, h2, l2, c2, v2 = RN.shuffle_series(o, h, l, c, v, starts, ends, 20261210)
        else:
            h2, l2, c2 = h, l, c
        atr = wilder(h2, l2, c2, starts, ends)
        t_, r_, cf_, hi_, lo_, sz_ = h1_touches(h2, l2, c2, atr, starts, ends, RATIOS)
        X = pd.DataFrame({"row": t_, "ri": r_, "ratio": RATIOS[r_], "fib": IS_FIB[r_].astype(bool), "cf": cf_, "hi": hi_, "lo": lo_, "size_atr": sz_})
        X["level"] = X.hi - X.ratio * (X.hi - X.lo); X["atr"] = atr[X.row.to_numpy()]
        X["d"] = D[X.row.to_numpy()]; X["tk"] = tk[X.row.to_numpy()]; X["L500"] = L500[X.row.to_numpy()]; X["close"] = c2[X.row.to_numpy()]
        X.to_parquet(f"{H}/data/h1_{tag}.parquet", index=False)
        log(tag, "H1 touches", len(X), "| liquid-500", int(X.L500.sum()), "| per ratio (liquid)", X[X.L500].ratio.value_counts().sort_index().to_dict())
    # H2 (real only)
    levels = np.array(FIB_D + ROUND_D + ODD_D, float); kind = np.array(["FIB"] * len(FIB_D) + ["ROUND"] * len(ROUND_D) + ["ODD"] * len(ODD_D))
    atr = wilder(h, l, c, starts, ends)
    t_, i_, s_ = h2_touches(h, l, c, starts, ends, levels)
    Y = pd.DataFrame({"row": t_, "level": levels[i_], "kind": kind[i_], "side": s_}); Y["atr"] = atr[Y.row.to_numpy()]
    Y["d"] = D[Y.row.to_numpy()]; Y["tk"] = tk[Y.row.to_numpy()]; Y["sym"] = bk.B["sym"].to_numpy()[Y.row.to_numpy()]; Y["L500"] = L500[Y.row.to_numpy()]
    S = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/massive/splits/splits_all.parquet")
    S = S[(S.split_from != S.split_to)]
    syms = pd.DataFrame({"tk": tk, "sym": bk.B["sym"].to_numpy()}).drop_duplicates()
    last = syms.merge(S.rename(columns={"ticker": "sym"})[["sym", "execution_date"]], on="sym").groupby("tk").execution_date.max()
    Y["last_split"] = Y.tk.map(last).fillna("0000-00-00")
    Y["unadjusted"] = Y.d >= Y.last_split
    Y.to_parquet(f"{H}/data/h2_real.parquet", index=False)
    Q = Y[Y.L500 & Y.unadjusted]
    log("H2 touches", len(Y), "| liquid-500 & after the last split", len(Q), "| by kind", Q.kind.value_counts().to_dict(), "| support / resistance", Q.side.value_counts().to_dict())
    log("H2 unadjusted share of liquid touches by year", Y[Y.L500].groupby(Y[Y.L500].d.str[:4]).unadjusted.mean().round(2).to_dict())
    log("done")


if __name__ == "__main__":
    main()
