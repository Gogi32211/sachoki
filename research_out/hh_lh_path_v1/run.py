"""HH_LH_PATH_V1 — descriptive anatomy of the path HH → L1 → LH1 → L2 → LH2: what separates a REAL top (the HH is not exceeded
for 120 bars after the state bar) from a FAKE one, measured on its own terms (no thresholds copied from the LL side).
User 2026-12-09 ("amisi magvari logika HH da LH ebze shegvizlia avawyot" → plan → "sarke ar ginda, gazome yvelaferi kargad"). No seal.

Events: typed HH pivot p (app swing chips 3-3, HH run ≥ 1 = an LH earlier in the series; research_out/hh_count_turn_v1 scan), the next
non-equal high pivot q1 is an LH (LH1, state bar c1 = q1 + 3); stage 2: the next non-equal high pivot after q1 is an LH again (LH2,
c2 = q2 + 3). L1 = lowest low strictly between p and q1, L2 = between q1 and q2. Everything used is known at the state bar.
Outcomes (120 bars after the state bar): REAL = no high above high_p; also Book60 A2 (market-excess, entry next open) and R2.
Control strata: distance of the state close below high_p (ATR terciles, MINE cuts) × HH number (1, 2, 3+) [9]; robustness × drop-1
size tercile [27]. Matched Δ = Σ w_k (P(real | x, k) − P(real | ¬x, k)); features = top vs bottom tercile.
"Tangible" = matched Δ ≥ 3 pp, same sign, MINE 2004-12 / VERIFY 2013-21 / HOLDOUT 2022-26 (signals also BH q ≤ 0.10).
Profile: the 2 strongest stage-1 and stage-2 path features are SELECTED ON MINE ONLY (|Δ| at 9 strata, both tangible-signed in MINE),
good side = their better MINE tercile; P(REAL) and A2 of the combinations are READ on VERIFY and HOLDOUT.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/hh_lh_path_v1/run.py
"""
import importlib.util
import json
import os
import sys
import time

import numpy as np
import pandas as pd
from numba import njit

H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_)
sys.path.insert(0, f"{RO}/ll_count_turn_v1")
import run as LLC  # noqa: E402  (Book21 via protocol_v2)
_sp = importlib.util.spec_from_file_location("hhcount", f"{RO}/hh_count_turn_v1/run.py")
HC = importlib.util.module_from_spec(_sp); _sp.loader.exec_module(HC)
_sp2 = importlib.util.spec_from_file_location("llpath", f"{RO}/ll_hl1_path_v1/run.py")
P1 = importlib.util.module_from_spec(_sp2); _sp2.loader.exec_module(P1)

LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
WIN = P1.WIN; HZ = 120; HH_, LH_ = HC.HH_, HC.LH_
EDGES = np.array([0.5, 1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10])
F1 = ["bars_HH_to_L1", "bars_L1_to_LH1", "drop1_atr", "bounce1", "lh1_below_hh_atr", "vol_drop1_vs_bounce1", "vol_HH_bar",
      "downclose_share_drop1", "upclose_share_bounce1", "gapdown_bars_drop1"]
F2 = ["bars_LH1_to_L2", "bars_L2_to_LH2", "drop2_atr", "l2_vs_l1_atr", "bounce2", "lh2_below_lh1_atr", "vol_drop2_vs_bounce2",
      "vol_drop2_vs_drop1", "vol_LH2_bar", "downclose_share_drop2", "bars_HH_to_LH2"]


@njit(cache=False)
def leg(o, h, l, c, v, a, b, atr):
    """the drop a → lowest low strictly between a and b → the bounce up to the pivot high b. Returns (Li, feats[10], touch bar)."""
    out = np.full(10, np.nan)
    li = a + 1
    for j in range(a + 1, b):
        if l[j] < l[li]:
            li = j
    drop = h[a] - l[li]
    vd = 0.0; nd = 0; dn = 0.0; gaps = 0
    for j in range(a + 1, li + 1):
        vd += v[j]; nd += 1
        if c[j] < c[j - 1]:
            dn += 1
        if h[j] < l[j - 1]:
            gaps += 1
    vb = 0.0; nb = 0; up = 0.0; tch = 0
    lvl = l[li] + 0.5 * drop
    for j in range(li + 1, b + 1):
        vb += v[j]; nb += 1
        if c[j] > c[j - 1]:
            up += 1
        if tch == 0 and h[j] >= lvl:
            tch = j - li
    pv = 0.0
    for j in range(a - 20, a):
        pv += v[j]
    out[0] = li - a; out[1] = b - li; out[2] = drop / atr
    out[3] = (h[b] - l[li]) / drop if drop > 0 else np.nan
    out[4] = (h[a] - h[b]) / atr
    out[5] = (vd / nd) / (vb / nb) if nd > 0 and nb > 0 and vb > 0 else np.nan
    out[6] = v[a] / (pv / 20.0) if pv > 0 else np.nan
    out[7] = dn / nd if nd > 0 else np.nan
    out[8] = up / nb if nb > 0 else np.nan
    out[9] = gaps
    return li, out, (tch if tch > 0 else 99)


@njit(cache=False)
def stage1(o, h, l, c, v, ends_of, p, q1, s1, atr):
    n = len(p); F = np.full((n, 10), np.nan); Li = np.full(n, -1, np.int64); T = np.zeros(n, np.int64); lab = np.zeros(n, np.int8)
    for x in range(n):
        if q1[x] - p[x] < 2:
            lab[x] = -2; continue
        li, f, t = leg(o, h, l, c, v, p[x], q1[x], atr[x])
        Li[x] = li; F[x] = f; T[x] = t
        e = s1[x]; end = e + 1 + HZ
        if end > ends_of[e]:
            lab[x] = -1; continue
        brk = False
        for j in range(e + 1, end):
            if h[j] > h[p[x]]:
                brk = True; break
        lab[x] = 2 if brk else 1
    return Li, F, T, lab


@njit(cache=False)
def stage2(o, h, l, c, v, ends_of, p, q1, q2, s2, L1, atr):
    n = len(p); F = np.full((n, 11), np.nan); Li = np.full(n, -1, np.int64); T = np.zeros(n, np.int64)
    lab = np.zeros(n, np.int8); lab1 = np.zeros(n, np.int8)
    for x in range(n):
        if q2[x] - q1[x] < 2 or L1[x] < 0:
            lab[x] = -2; continue
        li, f, t = leg(o, h, l, c, v, q1[x], q2[x], atr[x])
        vd1 = 0.0
        for j in range(p[x] + 1, L1[x] + 1):
            vd1 += v[j]
        vd1 /= (L1[x] - p[x])
        vd2 = 0.0
        for j in range(q1[x] + 1, li + 1):
            vd2 += v[j]
        vd2 /= (li - q1[x])
        Li[x] = li; T[x] = t
        F[x, 0] = f[0]; F[x, 1] = f[1]; F[x, 2] = f[2]; F[x, 3] = (l[li] - l[L1[x]]) / atr[x]; F[x, 4] = f[3]; F[x, 5] = f[4]
        F[x, 6] = f[5]; F[x, 7] = vd2 / vd1 if vd1 > 0 else np.nan
        pv = 0.0
        for j in range(q2[x] - 20, q2[x]):
            pv += v[j]
        F[x, 8] = v[q2[x]] / (pv / 20.0) if pv > 0 else np.nan
        F[x, 9] = f[7]; F[x, 10] = q2[x] - p[x]
        e = s2[x]; end = e + 1 + HZ
        if end > ends_of[e]:
            lab[x] = -1; continue
        b0 = False; b1 = False
        for j in range(e + 1, end):
            if h[j] > h[q1[x]]:
                b1 = True
            if h[j] > h[p[x]]:
                b0 = True; break
        lab[x] = 2 if b0 else 1
        lab1[x] = 2 if b1 else 1
    return Li, F, T, lab, lab1


@njit(cache=False)
def next_idx(ser, typ, a_t, b_t):
    """event x → index of the next event of type a_t or b_t in the same series (EQH skipped), −1 if none."""
    n = len(ser); nxt = np.full(n, -1, np.int64); cur = -1; last = -1
    for x in range(n - 1, -1, -1):
        if ser[x] != cur:
            cur = ser[x]; last = -1
        nxt[x] = last
        if typ[x] == a_t or typ[x] == b_t:
            last = x
    return nxt


@njit(cache=False)
def holds_high(h, ends_of, c, lvl, hz):
    n = len(c); out = np.zeros(n, np.int8)
    for x in range(n):
        e = c[x]; end = e + 1 + hz
        if end > ends_of[e]:
            out[x] = -1; continue
        ok = 1
        for j in range(e + 1, end):
            if h[j] > lvl[x]:
                ok = 2; break
        out[x] = ok
    return out


def matched_fn(strat, real, ns):
    def cells(pres, msk):
        a = np.bincount(strat[msk & pres & real], minlength=ns).astype(float); n1 = np.bincount(strat[msk & pres], minlength=ns).astype(float)
        m1 = np.bincount(strat[msk & real], minlength=ns).astype(float); N = np.bincount(strat[msk], minlength=ns).astype(float)
        return a, n1, m1, N

    def matched(a, n1, m1, N):
        n0 = N - n1; b0 = m1 - a; okk = (n1 > 0) & (n0 > 0)
        if n1[okk].sum() < 30:
            return None
        w = n1[okk] / n1[okk].sum()
        return float((w * (a[okk] / n1[okk] - b0[okk] / n0[okk])).sum() * 100)
    return cells, matched


def r1(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 1)


def features(F, names, W, real, strat9, strat27):
    c9, m9 = matched_fn(strat9, real, 9); c27, m27 = matched_fn(strat27, real, 27)
    out = {}
    for i, f in enumerate(names):
        xv = F[:, i]; fin = np.isfinite(xv)
        cut = np.nanpercentile(xv[W["MINE"] & fin], [33.33, 66.67]); t3 = np.where(fin, np.digitize(xv, cut), -1)
        o = {"cuts": [round(float(z), 3) for z in cut]}
        for w in WIN:
            both = W[w] & ((t3 == 2) | (t3 == 0))
            o[w] = r1(m9(*c9(t3 == 2, both))) if both.sum() else None
            o[w + "_27"] = r1(m27(*c27(t3 == 2, both))) if both.sum() else None
            o[w + "_real_by_tercile_%"] = [r1(real[W[w] & (t3 == t)].mean() * 100) for t in range(3)]
        vals = [o[w] for w in WIN]
        o["tangible"] = bool(all(v is not None and v >= 3 for v in vals) or all(v is not None and v <= -3 for v in vals))
        o["t3"] = t3
        out[f] = o
    return out


def a2_line(bk, rows, W, mask):
    return {w: {"n": int((mask & W[w]).sum()), "A2": r1(np.nanmean(bk.A2[rows[mask & W[w]]])) if (mask & W[w]).sum() else None,
                "R2_win_%": r1(np.nanmean(bk.R2[rows[mask & W[w]]] > 0) * 100) if (mask & W[w]).sum() else None} for w in WIN}


def lake_signals(bk, tk, D, P, state, LOC_off, W, real, strat, ns, dense_rows_key):
    """LOC_off: {name: (lo_offset_array, hi_offset_array)} relative to the pivot bar P (row units)."""
    import duckdb
    ev = pd.DataFrame({"k": np.arange(len(P)), "t": tk[P], "dP": D[P], "dC": D[state]})
    con = duckdb.connect(); con.register("ev", ev)
    J = con.execute(f"""WITH b AS (SELECT ticker, CAST(d AS VARCHAR) d, file_row_number AS rid FROM read_parquet('{LAKE}/bars_1d.parquet', file_row_number = true)
                          WHERE ticker IN (SELECT DISTINCT t FROM ev))
                        SELECT ev.k, x.rid AS rP, y.rid AS rC FROM ev JOIN b x ON x.ticker = ev.t AND x.d = ev.dP
                        JOIN b y ON y.ticker = ev.t AND y.d = ev.dC""").fetchdf(); con.close()
    rP = np.full(len(P), -1, np.int64); rC = np.full(len(P), -1, np.int64)
    rP[J.k.to_numpy()] = J.rP.to_numpy(); rC[J.k.to_numpy()] = J.rC.to_numpy()
    okj = (rP >= 0) & (rC >= 0) & ((rC - rP) == (state - P))
    log("lake join", int(okj.sum()), "of", len(P))
    meta = json.load(open(f"{LAKE}/atoms/atoms.json")); names = meta["names"]; cov = meta["coverage"]
    indptr = np.load(f"{LAKE}/atoms/indptr.npy"); rows = np.load(f"{LAKE}/atoms/rows.npy", mmap_mode="r")
    LOC = {k: (rP + a, rP + b) for k, (a, b) in LOC_off.items()}
    cells, matched = matched_fn(strat, real, ns)
    dec = W["MINE"] | W["VERIFY"]
    Wm = {w: W[w] & okj for w in WIN}
    tests, freq = [], {k: [] for k in LOC}

    def evaluate(nm, loc, pres):
        n_all = int((pres & dec & okj).sum())
        if n_all >= 500:
            freq[loc].append((nm, round(n_all / max(int((dec & okj).sum()), 1) * 100, 1), r1(real[pres & dec & okj].mean() * 100),
                              r1(real[~pres & dec & okj].mean() * 100)))
        if int((pres & Wm["MINE"]).sum()) < 200:
            return
        o = {"atom": nm, "loc": loc}
        for w in WIN:
            cl = cells(pres, Wm[w]); v_ = matched(*cl)
            o[w] = r1(v_); o[w + "_n"] = int(cl[1].sum())
            if w == "MINE":
                o["p"] = P1.cmh(*cl)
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
        vv = np.asarray(arr[np.where(rC >= 0, rC, 0)])
        for val in sorted(set(vv.tolist()) - {-1}):
            evaluate(f"{f}={val}", dense_rows_key, okj & (vv == val))
    qv = P1.bh([o["p"] for o in tests])
    for o, qq in zip(tests, qv):
        o["q"] = round(float(qq), 4); vals = [o[w] for w in WIN]
        o["tangible"] = bool(qq <= 0.10 and (all(v is not None and v >= 3 for v in vals) or all(v is not None and v <= -3 for v in vals)))
    tang = sorted([o for o in tests if o["tangible"]], key=lambda o: -min(abs(o[w]) for w in WIN))
    return {"tests": len(tests), "tangible": tang, "most_frequent": {loc: sorted(v, key=lambda z: -z[1])[:25] for loc, v in freq.items()}}


def main():
    bk = LLC.Book21(first="2004-01-02", last="2026-10-28")
    tk = bk.tk; D = bk.D; starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
    vol = bk.B.volume.to_numpy(float)
    row, ser, typ, mm, piv, llp = HC.scan_highs(bk.h, bk.l, starts, ends)
    nxt = next_idx(ser, typ, HH_, LH_)
    R = {}
    # ── baseline: every confirmed high pivot (HH / LH / EQH) — P(its own high is not exceeded in 120 bars) by distance below it
    okb = bk.ok[row]; rb = row[okb]; pb = piv[okb]; ab = bk.atrp[rb - 3] * bk.c[rb - 3]
    hb = holds_high(bk.h, bk.ends_of, rb, pb, HZ); db = (pb - bk.c[rb]) / ab
    endb = D[np.minimum(rb + 1 + HZ, bk.ends_of[rb] - 1)]
    Wb = {w: (D[rb] >= a) & (endb <= b) & (hb > 0) for w, (a, b) in WIN.items()}
    binb = np.digitize(db, EDGES); nbins = len(EDGES) + 1
    base = {w: (np.bincount(binb[Wb[w]], minlength=nbins), np.bincount(binb[Wb[w] & (hb == 1)], minlength=nbins)) for w in WIN}
    R["baseline_any_high_pivot_holds_%"] = {w: r1((hb[Wb[w]] == 1).mean() * 100) for w in WIN}
    R["baseline_any_high_pivot_A2"] = {w: r1(np.nanmean(bk.A2[rb[Wb[w]]])) for w in WIN}
    log("baseline any high pivot holds %", R["baseline_any_high_pivot_holds_%"], "A2", R["baseline_any_high_pivot_A2"])

    def vs_base(dist, state, own_hold, W):
        bins = np.digitize(dist, EDGES); o = {}
        for w in WIN:
            m = W[w] & (own_hold > 0)
            nbr = np.bincount(bins[m], minlength=nbins); rbr = np.bincount(bins[m & (own_hold == 1)], minlength=nbins)
            n_b, r_b = base[w]; okk = (n_b >= 50) & (nbr > 0)
            o[w] = r1((nbr[okk] / nbr[okk].sum() * (rbr[okk] / nbr[okk] - r_b[okk] / n_b[okk])).sum() * 100) if okk.any() else None
        return o

    # ── stage 1: HH → L1 → LH1
    s = (typ == HH_) & (mm >= 1) & (nxt >= 0); s[s] = typ[nxt[s]] == LH_
    x1 = np.flatnonzero(s); y1 = nxt[x1]
    p = row[x1] - 3; c1 = row[y1]; q1 = c1 - 3; m = mm[x1]
    ok = bk.ok[c1] & (p - 20 >= starts[np.searchsorted(starts, p, side="right") - 1])
    x1, y1, p, c1, q1, m = x1[ok], y1[ok], p[ok], c1[ok], q1[ok], m[ok]
    atr = bk.atrp[p] * bk.c[p]
    L1, Fa, Ta, lab1 = stage1(bk.o, bk.h, bk.l, bk.c, vol, bk.ends_of, p, q1, c1, atr)
    log("HH → LH1 events", len(p), {k: int((lab1 == v).sum()) for v, k in ((1, "REAL top"), (2, "FAKE"), (-1, "no 120 bars"), (-2, "too short"))})
    # what follows the LH1 (all, before dropping unlabeled)
    y2 = nxt[y1]; nt = np.where(y2 >= 0, typ[np.maximum(y2, 0)], -1); above_hh = (y2 >= 0) & (piv[np.maximum(y2, 0)] > bk.h[p])
    end1 = D[np.minimum(c1 + 1 + HZ, bk.ends_of[c1] - 1)]
    W1all = {w: (D[c1] >= a) & (end1 <= b) for w, (a, b) in WIN.items()}
    R["after_LH1_%"] = {w: {"LH2": r1((nt[W1all[w]] == LH_).mean() * 100),
                            "above_LH1_below_HH": r1(((nt == HH_) & ~above_hh)[W1all[w]].mean() * 100),
                            "above_HH": r1(((nt == HH_) & above_hh)[W1all[w]].mean() * 100),
                            "EQ_or_none": r1(((nt != LH_) & (nt != HH_))[W1all[w]].mean() * 100)} for w in WIN}
    log("after an LH1, the next high pivot is (%):", R["after_LH1_%"])
    use = np.isin(lab1, (1, 2))
    S1 = {k: z[use] for k, z in dict(p=p, q1=q1, c1=c1, m=m, atr=atr, L1=L1, F=Fa, T=Ta, lab=lab1, y1=y1, nt=nt, above=above_hh).items()}
    real1 = S1["lab"] == 1
    endS1 = D[np.minimum(S1["c1"] + 1 + HZ, bk.ends_of[S1["c1"]] - 1)]
    W1 = {w: (D[S1["c1"]] >= a) & (endS1 <= b) for w, (a, b) in WIN.items()}
    dist1 = (bk.h[S1["p"]] - bk.c[S1["c1"]]) / S1["atr"]
    dcut1 = np.percentile(dist1[W1["MINE"]], [33.33, 66.67]); d31 = np.digitize(dist1, dcut1)
    rcut1 = np.nanpercentile(S1["F"][W1["MINE"], 2], [33.33, 66.67]); r31 = np.digitize(S1["F"][:, 2], rcut1)
    st9_1 = d31 * 3 + (np.minimum(S1["m"], 3) - 1); st27_1 = st9_1 * 3 + r31
    dec1 = W1["MINE"] | W1["VERIFY"]
    R["stage1"] = {"events": int(use.sum()), "real_top_%": {w: r1(real1[W1[w]].mean() * 100) for w in WIN},
                   "real_by_distance_tercile_%": [r1(real1[dec1 & (d31 == t)].mean() * 100) for t in range(3)],
                   "distance_cuts_atr": dcut1.round(3).tolist(),
                   "A2_all": a2_line(bk, S1["c1"], W1, np.ones(len(real1), bool)),
                   "A2_real_vs_fake (hindsight, size of the stake)": {w: [r1(np.nanmean(bk.A2[S1["c1"][W1[w] & real1]])), r1(np.nanmean(bk.A2[S1["c1"][W1[w] & ~real1]]))] for w in WIN},
                   "typical_path": {f: [round(float(np.nanmedian(S1["F"][dec1 & real1, i])), 3), round(float(np.nanmedian(S1["F"][dec1 & ~real1, i])), 3)] for i, f in enumerate(F1)}}
    log("STAGE 1 real top %", R["stage1"]["real_top_%"], "by distance", R["stage1"]["real_by_distance_tercile_%"], "A2 all", {w: v["A2"] for w, v in R["stage1"]["A2_all"].items()})
    log("  A2 real vs fake (hindsight):", R["stage1"]["A2_real_vs_fake (hindsight, size of the stake)"])
    log("  typical path (median REAL vs FAKE):", R["stage1"]["typical_path"])
    PF1 = features(S1["F"], F1, W1, real1, st9_1, st27_1)
    log("  features stage 1 (matched top−bottom tercile, 9 strata M/V/H | 27 strata M/V/H):",
        {f: (o["MINE"], o["VERIFY"], o["HOLDOUT"], "|", o["MINE_27"], o["VERIFY_27"], o["HOLDOUT_27"], o["tangible"]) for f, o in PF1.items()})
    tcat1 = np.where(S1["T"] >= 99, 0, np.minimum(S1["T"], 4)).astype(int)
    labt = {0: "never", 1: "bar1", 2: "bar2", 3: "bar3", 4: "bar4+"}
    c9_1, m9_1 = matched_fn(st9_1, real1, 9)
    R["stage1"]["bounce1_50pct_touch"] = {w: {labt[k]: [r1(real1[W1[w] & (tcat1 == k)].mean() * 100), int((W1[w] & (tcat1 == k)).sum())] for k in range(5)} for w in WIN}
    R["stage1"]["touch_bar12_vs_never_pp"] = {w: r1(m9_1(*c9_1(np.isin(tcat1, (1, 2)), W1[w] & np.isin(tcat1, (0, 1, 2))))) for w in WIN}
    log("  bounce-1 first 50 % touch → real %:", R["stage1"]["bounce1_50pct_touch"], "| bar1-2 vs never", R["stage1"]["touch_bar12_vs_never_pp"])
    # branches after LH1 (own high holds vs any high pivot at the same distance)
    k2all = np.flatnonzero(S1["nt"] >= 0)
    yb = nxt[S1["y1"]]
    br_state = row[np.maximum(yb, 0)]; br_piv = piv[np.maximum(yb, 0)]
    okbr = (yb >= 0) & bk.ok[br_state]
    br_atr = bk.atrp[np.maximum(br_state - 3, 0)] * bk.c[np.maximum(br_state - 3, 0)]
    own = holds_high(bk.h, bk.ends_of, br_state, br_piv, HZ)
    hhh = holds_high(bk.h, bk.ends_of, br_state, bk.h[S1["p"]], HZ)
    endbr = D[np.minimum(br_state + 1 + HZ, bk.ends_of[br_state] - 1)]
    Wbr = {w: (D[br_state] >= a) & (endbr <= b) & okbr for w, (a, b) in WIN.items()}
    distbr = (br_piv - bk.c[br_state]) / br_atr
    BR = {"LH2": okbr & (S1["nt"] == LH_), "above LH1, below HH": okbr & (S1["nt"] == HH_) & ~S1["above"],
          "above HH (new high)": okbr & (S1["nt"] == HH_) & S1["above"]}
    R["branches_after_LH1"] = {}
    for nm, msk in BR.items():
        R["branches_after_LH1"][nm] = {"own_high_holds_%": {w: r1((own[msk & Wbr[w] & (own > 0)] == 1).mean() * 100) for w in WIN},
                                        "vs_any_high_pivot_same_distance_pp": vs_base(distbr, br_state, np.where(msk, own, 0), Wbr),
                                        "HH_holds_%": {w: r1((hhh[msk & Wbr[w] & (hhh > 0)] == 1).mean() * 100) for w in WIN},
                                        "A2": {w: r1(np.nanmean(bk.A2[br_state[msk & Wbr[w]]])) for w in WIN}}
    log("BRANCHES after LH1:", R["branches_after_LH1"])
    # ── stage 2: … → LH2
    k2 = np.flatnonzero(S1["nt"] == LH_)
    P = S1["p"][k2]; Q1 = S1["q1"][k2]; C2 = row[nxt[S1["y1"][k2]]]; Q2 = C2 - 3; M = S1["m"][k2]; A = S1["atr"][k2]; LL1 = S1["L1"][k2]; FA = S1["F"][k2]
    okc = bk.ok[C2]
    P, Q1, Q2, C2, M, A, LL1, FA = (z[okc] for z in (P, Q1, Q2, C2, M, A, LL1, FA))
    L2, Fb, Tb, lab2, labLH1 = stage2(bk.o, bk.h, bk.l, bk.c, vol, bk.ends_of, P, Q1, Q2, C2, LL1, A)
    use2 = np.isin(lab2, (1, 2))
    P, Q1, Q2, C2, M, A, LL1, FA, L2, Fb, Tb, lab2, labLH1 = (z[use2] for z in (P, Q1, Q2, C2, M, A, LL1, FA, L2, Fb, Tb, lab2, labLH1))
    real2 = lab2 == 1
    endS2 = D[np.minimum(C2 + 1 + HZ, bk.ends_of[C2] - 1)]
    W2 = {w: (D[C2] >= a) & (endS2 <= b) for w, (a, b) in WIN.items()}
    dec2 = W2["MINE"] | W2["VERIFY"]
    dist2 = (bk.h[P] - bk.c[C2]) / A
    # first check: LH2 state vs LH1 state at the same distance below the HH × HH number
    b1 = np.digitize(dist1, EDGES) * 3 + (np.minimum(S1["m"], 3) - 1); b2 = np.digitize(dist2, EDGES) * 3 + (np.minimum(M, 3) - 1); nb3 = nbins * 3
    fc = {}
    for w in WIN:
        n1b = np.bincount(b1[W1[w]], minlength=nb3); r1b = np.bincount(b1[W1[w] & real1], minlength=nb3)
        n2b = np.bincount(b2[W2[w]], minlength=nb3); r2b = np.bincount(b2[W2[w] & real2], minlength=nb3)
        okb3 = (n1b >= 30) & (n2b > 0); wg = n2b[okb3] / n2b[okb3].sum()
        fc[w] = {"LH1_stage_real_%": r1(real1[W1[w]].mean() * 100), "LH2_stage_real_%": r1(real2[W2[w]].mean() * 100),
                 "LH2_minus_LH1_same_distance_pp": r1((wg * (r2b[okb3] / n2b[okb3] - r1b[okb3] / n1b[okb3])).sum() * 100),
                 "median_distance_atr": [r1(np.median(dist1[W1[w]])), r1(np.median(dist2[W2[w]]))]}
    R["first_check_LH2_vs_LH1"] = fc
    log("FIRST CHECK (LH2 state vs LH1 state, same distance × HH number):", fc)
    dcut2 = np.percentile(dist2[W2["MINE"]], [33.33, 66.67]); d32 = np.digitize(dist2, dcut2)
    rcut2 = np.nanpercentile(FA[W2["MINE"], 2], [33.33, 66.67]); r32 = np.digitize(FA[:, 2], rcut2)
    st9_2 = d32 * 3 + (np.minimum(M, 3) - 1); st27_2 = st9_2 * 3 + r32
    FF = np.c_[FA, Fb]; NN = F1 + F2
    R["stage2"] = {"events": int(len(P)), "real_top_%": {w: r1(real2[W2[w]].mean() * 100) for w in WIN},
                   "LH1_holds_%": {w: r1((labLH1[W2[w]] == 1).mean() * 100) for w in WIN},
                   "real_by_distance_tercile_%": [r1(real2[dec2 & (d32 == t)].mean() * 100) for t in range(3)],
                   "A2_all": a2_line(bk, C2, W2, np.ones(len(real2), bool)),
                   "typical_path": {f: [round(float(np.nanmedian(FF[dec2 & real2, i])), 3), round(float(np.nanmedian(FF[dec2 & ~real2, i])), 3)] for i, f in enumerate(NN)}}
    log("STAGE 2 real top %", R["stage2"]["real_top_%"], "LH1 holds %", R["stage2"]["LH1_holds_%"], "by distance", R["stage2"]["real_by_distance_tercile_%"],
        "A2 all", {w: v["A2"] for w, v in R["stage2"]["A2_all"].items()})
    log("  typical path (median REAL vs FAKE):", R["stage2"]["typical_path"])
    PF2 = features(FF, NN, W2, real2, st9_2, st27_2)
    log("  features stage 2 (9 strata M/V/H | 27 strata M/V/H):",
        {f: (o["MINE"], o["VERIFY"], o["HOLDOUT"], "|", o["MINE_27"], o["VERIFY_27"], o["HOLDOUT_27"], o["tangible"]) for f, o in PF2.items()})
    tcat2 = np.where(Tb >= 99, 0, np.minimum(Tb, 4)).astype(int)
    c9_2, m9_2 = matched_fn(st9_2, real2, 9)
    R["stage2"]["bounce2_50pct_touch"] = {w: {labt[k]: [r1(real2[W2[w] & (tcat2 == k)].mean() * 100), int((W2[w] & (tcat2 == k)).sum())] for k in range(5)} for w in WIN}
    R["stage2"]["touch_bar12_vs_never_pp"] = {w: r1(m9_2(*c9_2(np.isin(tcat2, (1, 2)), W2[w] & np.isin(tcat2, (0, 1, 2))))) for w in WIN}
    ll2 = Fb[:, 3] < 0
    R["stage2"]["L2_below_L1_share_%"] = r1(ll2[dec2].mean() * 100)
    R["stage2"]["L2_below_L1_vs_above_pp"] = {w: r1(m9_2(*c9_2(ll2, W2[w]))) for w in WIN}
    log("  bounce-2 50 % touch:", R["stage2"]["bounce2_50pct_touch"], "| bar1-2 vs never", R["stage2"]["touch_bar12_vs_never_pp"],
        "| L2<L1 share", R["stage2"]["L2_below_L1_share_%"], "matched", R["stage2"]["L2_below_L1_vs_above_pp"])
    # ── profile: selected on MINE only, read on VERIFY / HOLDOUT
    def pick(PF, names, pool):
        cand = [(abs(PF[f]["MINE"]), f) for f in pool if PF[f]["MINE"] is not None and abs(PF[f]["MINE"]) >= 3]
        return [f for _, f in sorted(cand, reverse=True)[:2]]
    sel1 = pick(PF2, NN, F1); sel2 = pick(PF2, NN, F2)
    good = {}
    for f in sel1 + sel2:
        t3 = PF2[f]["t3"]; good[f] = (t3 == 2) if PF2[f]["MINE"] > 0 else (t3 == 0)
    g1 = np.logical_and.reduce([good[f] for f in sel1]) if sel1 else np.zeros(len(real2), bool)
    g2 = np.logical_and.reduce([good[f] for f in sel2]) if sel2 else np.zeros(len(real2), bool)
    bad1 = np.logical_and.reduce([(PF2[f]["t3"] == (0 if PF2[f]["MINE"] > 0 else 2)) for f in sel1]) if sel1 else np.zeros(len(real2), bool)
    bad2 = np.logical_and.reduce([(PF2[f]["t3"] == (0 if PF2[f]["MINE"] > 0 else 2)) for f in sel2]) if sel2 else np.zeros(len(real2), bool)
    c27, m27 = matched_fn(st9_2, real2, 9)
    prof = {}
    for nm, msk in (("both legs top-like", g1 & g2), ("leg 1 only", g1 & ~g2), ("leg 2 only", ~g1 & g2), ("neither", ~g1 & ~g2),
                    ("both legs opposite (bounce-like)", bad1 & bad2)):
        prof[nm] = {w: {"n": int((W2[w] & msk).sum()), "real_top_%": r1(real2[W2[w] & msk].mean() * 100) if (W2[w] & msk).sum() else None,
                        "matched_vs_rest_pp": r1(m27(*c27(msk, W2[w]))), "A2": r1(np.nanmean(bk.A2[C2[W2[w] & msk]])) if (W2[w] & msk).sum() else None,
                        "R2_win_%": r1(np.nanmean(bk.R2[C2[W2[w] & msk]] > 0) * 100) if (W2[w] & msk).sum() else None} for w in WIN}
    R["profile"] = {"selected_on_MINE": {"leg1": [(f, "high" if PF2[f]["MINE"] > 0 else "low", PF2[f]["cuts"]) for f in sel1],
                                         "leg2": [(f, "high" if PF2[f]["MINE"] > 0 else "low", PF2[f]["cuts"]) for f in sel2]}, "read": prof}
    log("PROFILE selected on MINE:", R["profile"]["selected_on_MINE"])
    log("PROFILE read:", {k: {w: (v[w]["real_top_%"], v[w]["matched_vs_rest_pp"], v[w]["A2"], v[w]["n"]) for w in WIN} for k, v in prof.items()})
    for PF in (PF1, PF2):
        for o in PF.values():
            o.pop("t3", None)
    R["stage1"]["features"] = PF1; R["stage2"]["features"] = PF2
    # ── lake signals (stage 1 at HH / L1 / LH1, stage 2 at L2 / LH2)
    off1 = {"HH": (np.zeros(len(S1["p"]), np.int64), np.full(len(S1["p"]), 3)), "L1": (S1["L1"] - S1["p"] - 1, S1["L1"] - S1["p"] + 1),
            "LH1": (S1["q1"] - S1["p"], S1["c1"] - S1["p"])}
    R["stage1"]["signals"] = lake_signals(bk, tk, D, S1["p"], S1["c1"], off1, W1, real1, st9_1, 9, "LH1")
    log("STAGE 1 signal tests", R["stage1"]["signals"]["tests"], "tangible", len(R["stage1"]["signals"]["tangible"]),
        "top-side", sum(o["MINE"] > 0 for o in R["stage1"]["signals"]["tangible"]), "bounce-side", sum(o["MINE"] < 0 for o in R["stage1"]["signals"]["tangible"]))
    for o in R["stage1"]["signals"]["tangible"][:40]:
        log("  T1", o["loc"], o["atom"], o["MINE"], o["VERIFY"], o["HOLDOUT"], "n", o["MINE_n"], o["VERIFY_n"], o["HOLDOUT_n"], "q", o["q"])
    off2 = {"L2": (L2 - P - 1, L2 - P + 1), "LH2": (Q2 - P, C2 - P)}
    R["stage2"]["signals"] = lake_signals(bk, tk, D, P, C2, off2, W2, real2, st9_2, 9, "LH2")
    log("STAGE 2 signal tests", R["stage2"]["signals"]["tests"], "tangible", len(R["stage2"]["signals"]["tangible"]),
        "top-side", sum(o["MINE"] > 0 for o in R["stage2"]["signals"]["tangible"]), "bounce-side", sum(o["MINE"] < 0 for o in R["stage2"]["signals"]["tangible"]))
    for o in R["stage2"]["signals"]["tangible"][:40]:
        log("  T2", o["loc"], o["atom"], o["MINE"], o["VERIFY"], o["HOLDOUT"], "n", o["MINE_n"], o["VERIFY_n"], o["HOLDOUT_n"], "q", o["q"])
    json.dump(R, open(f"{H_}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("done")


if __name__ == "__main__":
    main()
