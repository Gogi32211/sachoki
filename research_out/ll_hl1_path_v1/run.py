"""LL_HL1_PATH_V1 — descriptive anatomy of the path LL → (swing high H) → HL1, REAL (the LL holds) vs FAKE (price breaks the LL).
User 2026-12-09 ("dabechdva ar gvinda jer … LL kargad gaanalizo … LL-is shemdegi HL … misasvleli gza LL-HL1 mteli barebis struqtura
… ra signalebi chndeba iq"), 5-line plan approved ("ki, daiwye"). No seal.

Events: a typed LL pivot p (app swing chips, 3-3, known on p + 3) whose next non-equal low pivot q is an HL (= HL1), state bar
cq = q + 3 (Book21 ok); H = the highest high strictly between p and q. Outcome (120 bars after cq): REAL = no low below low_p;
FAKE = a low below low_p. Everything used is known at cq.
Path features: bars LL→H, bars H→HL1, rally (H − low_p) / ATR_p, retrace (H − low_q) / (H − low_p), HL1 height (low_q − low_p) / ATR_p,
rally vs pullback mean volume, LL-bar volume / prior 20, share of up-closes in the rally and in the pullback, gap-ups in the rally.
Signals (Analytics lake, 2004+ history): present in the LL window [p, p+3], the H window [H−1, H+1], the HL1 window [q, cq]; dense
P:/C: values on p (LL) and on cq (HL1).
Control: distance of the cq close from low_p in ATR (terciles, MINE cuts) × LL number (1, 2, 3+) = 9 strata; matched Δ = Σ w_k (P(real |
x, k) − P(real | not x, k)); for path features x = top tercile vs bottom tercile. CMH p in MINE, BH-FDR over all signal tests.
Pre-registered "tangible": matched Δ ≥ 3 pp with the same sign in MINE (2004-12), VERIFY (2013-21) AND HOLDOUT (2022-26); signals also
q ≤ 0.10. Everything else is description.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/ll_hl1_path_v1/run.py
"""
import json
import os
import sys
import time

import numpy as np
import pandas as pd
from numba import njit

H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_)
sys.path.insert(0, f"{RO}/ll_count_turn_v1")
import run as LLC  # noqa: E402  (scan_lows; puts protocol_v2 on the path)

LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"
t0 = time.time()
log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
WIN = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
HZ = 120
HL_, LL_ = 4, 5          # = ll_count_turn_v1 codes
EXAMPLES = [("WDAY", "2022-11-04"), ("WDAY", "2022-10-13"), ("WDAY", "2026-04-09"), ("WDAY", "2026-06-22"), ("MSFT", "2022-11-04"),
            ("MSFT", "2022-10-13"), ("MSFT", "2025-04-07"), ("MSFT", "2026-06-25"), ("HRTG", "2022-11-10"), ("HRTG", "2022-10-21"),
            ("HRTG", "2026-06-03")]


@njit(cache=False)
def pairs(row, ser, typ):
    """LL event x → the next non-equal low event y in the same series, if it is an HL."""
    n = len(row); nxt = np.full(n, -1, np.int64); cur = -1; last = -1
    for x in range(n - 1, -1, -1):
        if ser[x] != cur:
            cur = ser[x]; last = -1
        nxt[x] = last
        if typ[x] == HL_ or typ[x] == LL_:
            last = x
    return nxt


@njit(cache=False)
def path(o, h, l, c, v, ends_of, p, q, cq, atr):
    n = len(p)
    Hi = np.full(n, -1, np.int64); out = np.full((n, 9), np.nan); lab = np.zeros(n, np.int8)
    for x in range(n):
        a = p[x]; b = q[x]; e = cq[x]
        if b - a < 2:
            lab[x] = -2; continue
        hi = a + 1
        for j in range(a + 1, b):
            if h[j] > h[hi]:
                hi = j
        Hi[x] = hi
        up = 0.0; vu = 0.0; nu = 0; gaps = 0
        for j in range(a + 1, hi + 1):
            if c[j] > c[j - 1]:
                up += 1
            if l[j] > h[j - 1]:
                gaps += 1
            vu += v[j]; nu += 1
        dn = 0.0; vd = 0.0; nd = 0
        for j in range(hi + 1, b + 1):
            if c[j] > c[j - 1]:
                dn += 1
            vd += v[j]; nd += 1
        pv = 0.0
        for j in range(a - 20, a):
            pv += v[j]
        rally = h[hi] - l[a]
        out[x, 0] = hi - a; out[x, 1] = b - hi; out[x, 2] = rally / atr[x]
        out[x, 3] = (h[hi] - l[b]) / rally if rally > 0 else np.nan
        out[x, 4] = (l[b] - l[a]) / atr[x]
        out[x, 5] = (vu / nu) / (vd / nd) if nd > 0 and vd > 0 else np.nan
        out[x, 6] = v[a] / (pv / 20.0) if pv > 0 else np.nan
        out[x, 7] = up / nu if nu > 0 else np.nan
        out[x, 8] = dn / nd if nd > 0 else np.nan
        end = e + 1 + HZ
        if end > ends_of[e]:
            lab[x] = -1; continue
        brk = False
        for j in range(e + 1, end):
            if l[j] < l[a]:
                brk = True; break
        lab[x] = 2 if brk else 1
    return Hi, out, lab


FEAT = ["bars_LL_to_H", "bars_H_to_HL1", "rally_atr", "retrace", "hl1_height_atr", "vol_rally_vs_pullback", "vol_LL_climax",
        "upclose_share_rally", "upclose_share_pullback"]


def cmh(a, n1, m1, N):
    from math import erf, sqrt
    ok = N > 1
    a, n1, m1, N = a[ok], n1[ok], m1[ok], N[ok]
    E = n1 * m1 / N; V = n1 * (N - n1) * m1 * (N - m1) / (N * N * (N - 1)); v = V.sum()
    if v <= 0:
        return 1.0
    z = (a.sum() - E.sum()) / sqrt(v)
    return 2 * (1 - 0.5 * (1 + erf(abs(z) / sqrt(2))))


def bh(p):
    p = np.asarray(p, float); n = len(p); o = np.argsort(p); qq = np.empty(n)
    r = p[o] * n / (np.arange(n) + 1); qq[o] = np.minimum.accumulate(r[::-1])[::-1]
    return np.minimum(qq, 1.0)


def main():
    bk = LLC.Book21(first="2004-01-02", last="2026-10-28")
    tk = bk.tk; D = bk.D; starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
    dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy()
    L5 = bk.ok & (rk <= 500)
    vol = bk.B.volume.to_numpy(float)
    row, ser, typ, mm, piv, hhp = LLC.scan_lows(bk.h, bk.l, starts, ends)
    nxt = pairs(row, ser, typ)
    sel = (typ == LL_) & (mm >= 1) & (nxt >= 0)
    sel[sel] = typ[nxt[sel]] == HL_
    x = np.flatnonzero(sel)
    p = row[x] - 3; cq = row[nxt[x]]; q = cq - 3; m = mm[x]
    ok = bk.ok[cq] & (p - 20 >= starts[np.searchsorted(starts, p, side="right") - 1])
    p, q, cq, m = p[ok], q[ok], cq[ok], m[ok]
    atr = bk.atrp[p] * bk.c[p]
    Hi, F, lab = path(bk.o, bk.h, bk.l, bk.c, vol, bk.ends_of, p, q, cq, atr)
    log("LL→HL1 events", len(p), {k: int((lab == v).sum()) for v, k in ((1, "REAL"), (2, "FAKE"), (-1, "no 120 bars"), (-2, "too short"))})
    use = np.isin(lab, (1, 2))
    p, q, cq, m, atr, Hi, F, lab = (z[use] for z in (p, q, cq, m, atr, Hi, F, lab))
    real = lab == 1
    dlow = (bk.c[cq] - bk.l[p]) / atr
    end_d = D[np.minimum(cq + 1 + HZ, bk.ends_of[cq] - 1)]
    W = {w: (D[cq] >= a) & (end_d <= b) for w, (a, b) in WIN.items()}
    dcut = np.percentile(dlow[W["MINE"]], [33.33, 66.67]); d3 = np.digitize(dlow, dcut)
    strat = d3 * 3 + (np.minimum(m, 3) - 1)
    R = {"events": int(len(p)), "real_%": {w: round(float(real[W[w]].mean()) * 100, 1) for w in WIN},
         "real_by_distance_tercile_%": [round(float(real[(W["MINE"] | W["VERIFY"]) & (d3 == t)].mean()) * 100, 1) for t in range(3)],
         "distance_cuts_atr": dcut.round(3).tolist()}
    dec = W["MINE"] | W["VERIFY"]
    R["typical_path"] = {f: {"REAL_median": round(float(np.nanmedian(F[dec & real, i])), 3), "FAKE_median": round(float(np.nanmedian(F[dec & ~real, i])), 3)}
                         for i, f in enumerate(FEAT)}
    log("events used", len(p), "real %", R["real_%"], "by distance", R["real_by_distance_tercile_%"])
    log("typical path (median REAL vs FAKE):", {f: (v["REAL_median"], v["FAKE_median"]) for f, v in R["typical_path"].items()})

    def cells(pres, msk):
        a = np.bincount(strat[msk & pres & real], minlength=9).astype(float); n1 = np.bincount(strat[msk & pres], minlength=9).astype(float)
        m1 = np.bincount(strat[msk & real], minlength=9).astype(float); N = np.bincount(strat[msk], minlength=9).astype(float)
        return a, n1, m1, N

    def matched(a, n1, m1, N):
        n0 = N - n1; b0 = m1 - a; okk = (n1 > 0) & (n0 > 0)
        if n1[okk].sum() < 30:
            return None
        w = n1[okk] / n1[okk].sum()
        return float((w * (a[okk] / n1[okk] - b0[okk] / n0[okk])).sum() * 100)

    # ── path features: top vs bottom tercile, matched
    PF = {}
    for i, f in enumerate(FEAT):
        xv = F[:, i]; fin = np.isfinite(xv)
        cut = np.nanpercentile(xv[W["MINE"] & fin], [33.33, 66.67]); t3 = np.where(fin, np.digitize(xv, cut), -1)
        o = {"cuts": [round(float(z), 3) for z in cut]}
        for w in WIN:
            hi_ = W[w] & (t3 == 2); lo_ = W[w] & (t3 == 0); both = hi_ | lo_
            o[w] = None if both.sum() == 0 else (None if (v := matched(*cells(t3 == 2, both))) is None else round(v, 1))
            o[w + "_real_by_tercile_%"] = [round(float(real[W[w] & (t3 == t)].mean()) * 100, 1) for t in range(3)]
        vals = [o[w] for w in WIN]
        o["tangible"] = bool(all(v is not None and v >= 3 for v in vals) or all(v is not None and v <= -3 for v in vals))
        PF[f] = o
    R["path_features"] = PF
    log("path features (matched top − bottom tercile, MINE / VERIFY / HOLDOUT):", {f: (o["MINE"], o["VERIFY"], o["HOLDOUT"], o["tangible"]) for f, o in PF.items()})
    # ── lake
    import duckdb
    ev = pd.DataFrame({"k": np.arange(len(p)), "t": tk[p], "dP": D[p], "dC": D[cq]})
    con = duckdb.connect(); con.register("ev", ev)
    J = con.execute(f"""WITH b AS (SELECT ticker, CAST(d AS VARCHAR) d, file_row_number AS rid FROM read_parquet('{LAKE}/bars_1d.parquet', file_row_number = true)
                          WHERE ticker IN (SELECT DISTINCT t FROM ev))
                        SELECT ev.k, x.rid AS rP, y.rid AS rC FROM ev JOIN b x ON x.ticker = ev.t AND x.d = ev.dP
                        JOIN b y ON y.ticker = ev.t AND y.d = ev.dC""").fetchdf(); con.close()
    rP = np.full(len(p), -1, np.int64); rC = np.full(len(p), -1, np.int64)
    rP[J.k.to_numpy()] = J.rP.to_numpy(); rC[J.k.to_numpy()] = J.rC.to_numpy()
    okj = (rP >= 0) & (rC >= 0) & ((rC - rP) == (cq - p))
    rH = rP + (Hi - p); rQ = rP + (q - p)
    log("lake join", int(okj.sum()), "of", len(p))
    meta = json.load(open(f"{LAKE}/atoms/atoms.json")); names = meta["names"]; cov = meta["coverage"]
    indptr = np.load(f"{LAKE}/atoms/indptr.npy"); rows = np.load(f"{LAKE}/atoms/rows.npy", mmap_mode="r")
    LOC = {"LL": (rP, rP + 3), "H": (rH - 1, rH + 1), "HL1": (rQ, rC)}
    tests, freq = [], {k: [] for k in LOC}
    Wm = {w: W[w] & okj for w in WIN}

    def evaluate(nm, loc, pres):
        n_all = int((pres & dec & okj).sum())
        if n_all >= 500:
            freq[loc].append((nm, round(n_all / int((dec & okj).sum()) * 100, 1), round(float(real[pres & dec & okj].mean()) * 100, 1),
                              round(float(real[~pres & dec & okj].mean()) * 100, 1)))
        if int((pres & Wm["MINE"]).sum()) < 200:
            return
        o = {"atom": nm, "loc": loc}
        for w in WIN:
            cl = cells(pres, Wm[w]); v = matched(*cl)
            o[w] = None if v is None else round(v, 1); o[w + "_n"] = int(cl[1].sum())
            if w == "MINE":
                o["p"] = cmh(*cl)
        tests.append(o)

    for j, nm in enumerate(names):
        if not (cov.get(nm) or {}).get("hist"):
            continue
        Rr = np.asarray(rows[indptr[j]:indptr[j + 1]])
        if len(Rr) < 1000:
            continue
        for loc, (a, b) in LOC.items():
            evaluate(nm, loc, okj & (np.searchsorted(Rr, b, side="right") > np.searchsorted(Rr, a, side="left")))
    for f in sorted(z[:-4] for z in os.listdir(f"{LAKE}/atoms/dense") if z.endswith(".npy")):
        arr = np.load(f"{LAKE}/atoms/dense/{f}.npy", mmap_mode="r")
        for loc, rr in (("LL", rP), ("HL1", rC)):
            vv = np.asarray(arr[np.where(rr >= 0, rr, 0)])
            for val in sorted(set(vv.tolist()) - {-1}):
                evaluate(f"{f}={val}", loc, okj & (vv == val))
    qv = bh([o["p"] for o in tests])
    for o, qq in zip(tests, qv):
        o["q"] = round(float(qq), 4); vals = [o[w] for w in WIN]
        o["tangible"] = bool(qq <= 0.10 and (all(v is not None and v >= 3 for v in vals) or all(v is not None and v <= -3 for v in vals)))
    tang = sorted([o for o in tests if o["tangible"]], key=lambda o: -min(abs(o[w]) for w in WIN))
    R["signal_tests"] = len(tests); R["tangible_signals"] = tang
    R["most_frequent"] = {loc: sorted(v, key=lambda z: -z[1])[:30] for loc, v in freq.items()}
    log("signal tests", len(tests), "tangible", len(tang))
    for o in tang[:40]:
        log("TANGIBLE", o["loc"], o["atom"], "MINE", o["MINE"], "VER", o["VERIFY"], "HOLD", o["HOLDOUT"], "n", o["MINE_n"], o["VERIFY_n"], o["HOLDOUT_n"], "q", o["q"])
    for loc in LOC:
        log("FREQ", loc, [(a, s, r_, r0) for a, s, r_, r0 in R["most_frequent"][loc][:12]])
    # ── examples (every lake atom incl. prod-only ones, one pass over the atoms)
    ex, ex_k = [], []
    pos = {(tk[pp], D[pp]): k for k, pp in enumerate(p)}
    for t, d in EXAMPLES:
        k = pos.get((t, d))
        if k is None:
            ex.append({"ticker": t, "LL": d, "note": "not an LL→HL1 event here"}); continue
        e = {"ticker": t, "LL": d, "LL_low": round(float(bk.l[p[k]]), 2), "H": D[Hi[k]], "H_high": round(float(bk.h[Hi[k]]), 2),
             "HL1": D[q[k]], "HL1_low": round(float(bk.l[q[k]]), 2), "confirmed": D[cq[k]], "outcome": "REAL" if real[k] else "FAKE",
             "dist_atr": round(float(dlow[k]), 2), "LL_number": int(m[k]), **{f: round(float(F[k, i]), 3) for i, f in enumerate(FEAT)},
             "_k": int(k), "signals": {loc: [] for loc in LOC}}
        ex.append(e)
        if okj[k]:
            ex_k.append(len(ex) - 1)
    for j, nm in enumerate(names):
        Rr = rows[indptr[j]:indptr[j + 1]]
        if len(Rr) == 0:
            continue
        for ei in ex_k:
            k = ex[ei]["_k"]
            for loc, (a_, b_) in LOC.items():
                if np.searchsorted(Rr, b_[k], side="right") > np.searchsorted(Rr, a_[k], side="left"):
                    ex[ei]["signals"][loc].append(nm)
    for e in ex:
        if "signals" in e:
            e["tangible_present"] = [f'{o["loc"]}:{o["atom"]}' for o in tang if o["atom"] in e["signals"].get(o["loc"], [])]
            log("EXAMPLE", e["ticker"], e["LL"], e["outcome"], "H", e["H"], "HL1", e["HL1"], "tangible present", e["tangible_present"])
    R["examples"] = ex
    json.dump(R, open(f"{H_}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("done")


if __name__ == "__main__":
    main()
