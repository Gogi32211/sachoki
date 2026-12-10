"""FAKE_BREAK_V1 — zone fake-breakouts (descriptive; user 2026-12-10: "zonebidan fsevdo gargvevebis identificirebaa … roca zona
gairRva mogvca signali magram mere isev zonaSi Semovida Semdeg barSi an ramodenimeSI … xshirad faik gargvevis mere sapirispiro mxares
xdeba xolme zrda didi"; plan approved "ki, daiwye am rigit").

Zone = the app's ▭ box (ai_journal.structure.box_causal = bases.track_causal, BOX_CFG, causal; the 🧩 STRUCT row's detector).
Break = the app's box exit: a close beyond the box ± ½ ATR (bar t; up or down). marked = the exit is drawn (BOX_COOL rule).
Re-entry k = the first bar t+1 … t+20 whose close is back inside [floor, ceiling]. FAKE = k ≤ 5 (k = 1 · 2-3 · 4-5); HELD = no
re-entry in 5 bars.
Outcomes (bar by bar, a bar touching both counts as the stop):
  from the re-entry bar r = t+k (fakes): OPP = the opposite box edge is reached before the fake's extreme is exceeded (60 bars);
     OPPX = a close beyond the opposite edge ± ½ ATR (an opposite exit) before that; MFE20 / MAE20 in ATR toward / against the
     opposite side; RET20 % signed toward the opposite side.
  from bar t+5 for EVERY break (fake or held, the same clock): OPP5 / OPPX5 with the stop = the extreme of bars t … t+5.
REAL = Book21 chains with a liquid-500 day (exit on a liquid-500 day); NULL = the same chains with shuffled bars
(swing_laws_mtf/run_null.shuffle_series, seed 20261210), same detector, same ATR (Wilder 14) and volume average (20) on both.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/fake_break_v1/features.py real|null"""
import os
import sys
import time

import numpy as np
import pandas as pd
import multiprocessing as mp

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{RO}/swing_laws_mtf")
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from ai_journal.structure import box_causal  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
NW = int(os.environ.get("WORKERS", 6))
FIRST, LAST = "2004-01-02", "2026-10-28"
HZ = 60
COLS = ["row", "up", "marked", "floor", "ceil", "tol", "blen", "hpct", "dist", "ext", "volr_t", "volr_r", "k", "pos_r",
        "opp", "oppx", "mfe20", "mae20", "ret20", "opp5", "oppx5", "atr"]


def wilder_atr(h, l, c, n=14):
    pc = np.r_[np.nan, c[:-1]]
    tr = np.nanmax(np.c_[h - l, np.abs(h - pc), np.abs(l - pc)], axis=1)
    return pd.Series(tr).ewm(alpha=1 / n, adjust=False, min_periods=n).mean().to_numpy()


def race(h, l, c, a, b, up_break, fl, ce, tol, stop):
    """bars a … b: the opposite edge (OPP) / an opposite exit close (OPPX) before the stop. 1 = reached, 0 = stopped, −1 = neither."""
    opp = oppx = -1
    for j in range(a, b + 1):
        if up_break:                                   # failed up-break → look down
            hit_s = h[j] > stop
            if opp == -1:
                opp = 0 if hit_s else (1 if l[j] <= fl else -1)
            if oppx == -1:
                oppx = 0 if hit_s else (1 if c[j] < fl - tol else -1)
        else:
            hit_s = l[j] < stop
            if opp == -1:
                opp = 0 if hit_s else (1 if h[j] >= ce else -1)
            if oppx == -1:
                oppx = 0 if hit_s else (1 if c[j] > ce + tol else -1)
        if opp != -1 and oppx != -1:
            break
    return opp, oppx


def exits_of(h, l, c, v):
    n = len(c); atr = wilder_atr(h, l, c); av = pd.Series(v).rolling(20, min_periods=20).mean().to_numpy()
    bs, marks = box_causal(h, l, c, atr)
    mk = {m["i"] for m in marks}
    out = []
    for b in bs:
        if not b["exit"]:
            continue
        t, dr = b["exit"]; r = b["rep"]; up = dr == "up"
        fl, ce, tol = float(r["floor"]), float(r["ceil"]), float(r["tol"]); a = atr[t]
        if not (np.isfinite(a) and a > 0) or t + 6 >= n:
            continue
        k = 99
        for j in range(1, 21):
            if t + j >= n:
                break
            if fl <= c[t + j] <= ce:
                k = j; break
        e_end = min(t + (k if k <= 5 else 5), n - 1)
        if up:
            ext = (h[t:e_end + 1].max() - ce) / a; dist = (c[t] - ce) / a
        else:
            ext = (fl - l[t:e_end + 1].min()) / a; dist = (fl - c[t]) / a
        volr_t = v[t] / av[t] if av[t] > 0 else np.nan
        opp = oppx = -2; mfe = mae = ret = np.nan; volr_r = pos_r = np.nan
        if k <= 5:
            rr = t + k
            volr_r = v[rr] / av[rr] if av[rr] > 0 else np.nan
            pos_r = (c[rr] - fl) / (ce - fl) if ce > fl else np.nan
            if rr + HZ < n:
                stop = h[t:rr + 1].max() if up else l[t:rr + 1].min()
                opp, oppx = race(h, l, c, rr + 1, rr + HZ, up, fl, ce, tol, stop)
            if rr + 20 < n:
                ar = atr[rr]
                if up:
                    mfe = (c[rr] - l[rr + 1:rr + 21].min()) / ar; mae = (h[rr + 1:rr + 21].max() - c[rr]) / ar; ret = (c[rr] / c[rr + 20] - 1) * 100
                else:
                    mfe = (h[rr + 1:rr + 21].max() - c[rr]) / ar; mae = (c[rr] - l[rr + 1:rr + 21].min()) / ar; ret = (c[rr + 20] / c[rr] - 1) * 100
        opp5 = oppx5 = -2
        if t + 5 + HZ < n:
            stop5 = h[t:t + 6].max() if up else l[t:t + 6].min()
            opp5, oppx5 = race(h, l, c, t + 6, t + 5 + HZ, up, fl, ce, tol, stop5)
        out.append((t, up, t in mk, fl, ce, tol, t - int(r["s"]), (ce - fl) / max(fl, 1e-9) * 100, dist, ext, volr_t, volr_r, k, pos_r,
                    opp, oppx, mfe, mae, ret, opp5, oppx5, a))
    return out


G = {}


def _one(se):
    s, e = se
    if e - s < 60:
        return []
    return [(s + x[0],) + x[1:] for x in exits_of(G["h"][s:e], G["l"][s:e], G["c"][s:e], G["v"][s:e])]


def main(tag):
    from book2 import Book21
    bk = Book21(first=FIRST, last=LAST)
    dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy()
    L5 = bk.ok & (rk <= 500)
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], bk.n].astype(np.int64)
    o, h, l, c = (np.asarray(z, float) for z in (bk.o, bk.h, bk.l, bk.c)); v = bk.B.volume.to_numpy(float)
    if tag == "null":
        import run_null as RN
        o, h, l, c, v = RN.shuffle_series(o, h, l, c, v, starts, ends, 20261210)
    G.update(h=h, l=l, c=c, v=v)
    wset = set(np.unique(bk.tk[L5]))
    se = [(int(s), int(e)) for s, e in zip(starts, ends) if bk.tk[s] in wset]
    lim = int(os.environ.get("LIMIT", 0))
    if lim:
        se = se[::max(len(se) // lim, 1)][:lim]
    log(tag, "chains with a liquid-500 day", len(se), "bars", sum(e - s for s, e in se))
    out = []
    with mp.get_context("fork").Pool(NW) as pool:
        for i, r in enumerate(pool.imap_unordered(_one, se, chunksize=4)):
            out += r
            if i % 500 == 0:
                log(tag, "chains", i, "exits", len(out))
    U = pd.DataFrame(out, columns=COLS).sort_values("row").reset_index(drop=True)
    r = U.row.to_numpy()
    U["l5"] = L5[r]; U["tk"] = bk.tk[r]; U["sym"] = bk.B.sym.to_numpy()[r]; U["d"] = bk.D[r]
    if tag == "real":
        A2 = np.asarray(bk.A2, float)
        rr = r + np.where(U.k.to_numpy() <= 5, U.k.to_numpy(), 0)
        U["A2_r"] = np.where(U.k.to_numpy() <= 5, A2[np.minimum(rr, bk.n - 1)], np.nan)
        U["A2_t5"] = A2[np.minimum(r + 5, bk.n - 1)]
        U["close"] = bk.c[r]
    E = U[U.l5].drop(columns="l5").reset_index(drop=True)
    E.to_parquet(f"{H}/data/exits_{tag}{'_test' if lim else ''}.parquet", index=False)
    kk = E.k.to_numpy()
    log(tag, "exits on liquid-500 days", len(E), "up share", round(E.up.mean(), 3), "| k=1", round((kk == 1).mean(), 3), "k2-3",
        round(((kk >= 2) & (kk <= 3)).mean(), 3), "k4-5", round(((kk >= 4) & (kk <= 5)).mean(), 3), "held", round((kk > 5).mean(), 3))


if __name__ == "__main__":
    main(sys.argv[1])
