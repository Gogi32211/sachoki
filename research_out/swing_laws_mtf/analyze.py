"""SWING_LAWS_MTF — the law tables of one timeframe from its arrays (see laws.py). `analyze(tf, A)` → dict (JSON-ready).
A: dict of numpy arrays o, h, l, c, v (float64), year (int16), liquid (bool), series_ticker (array of ticker per series), starts, ends."""
from __future__ import annotations

import numpy as np
from numba import njit

import laws as LW

ERAS = {"2004-12": (2004, 2012), "2013-21": (2013, 2021), "2022-26": (2022, 2026)}
SIZE_BINS = [2, 3, 4, 6, 8]; SIZE_LAB = ["<2", "2-3", "3-4", "4-6", "6-8", "≥8"]
RETR_BINS = [0.382, 0.5, 0.618, 0.786, 1.0]; RETR_LAB = ["<38.2", "38.2-50", "50-61.8", "61.8-78.6", "78.6-100", "≥100 (broke)"]


def r1(x, k=1):
    return None if x is None or not np.isfinite(x) else round(float(x), k)


def share(mask, base):
    n = int(base.sum())
    return None if n < 30 else round(float((mask & base).sum()) / n * 100, 1)


@njit(cache=False)
def base_feats(h, l, atr, a_bars, starts_of):
    n = len(a_bars); rng = np.full(n, np.nan); tests = np.full(n, np.nan)
    for x in range(n):
        a = a_bars[x]
        if a - 60 < starts_of[x] or not (atr[a] > 0):
            continue
        mx = h[a - 40]; mn = l[a - 40]
        for j in range(a - 40, a):
            if h[j] > mx:
                mx = h[j]
            if l[j] < mn:
                mn = l[j]
        rng[x] = (mx - mn) / atr[a]
        t = 0
        for j in range(a - 57, a - 3):
            if l[j] == min(l[j - 3:j + 4].min(), l[j]) and abs(l[j] - l[a]) <= 0.5 * atr[a]:
                t += 1
        tests[x] = t
    return rng, tests


def analyze(tf, A):
    o, h, l, c, v = (A[k] for k in ("o", "h", "l", "c", "v"))
    year = A["year"]; liq = A["liquid"]; starts = A["starts"]; ends = A["ends"]
    ends_of = np.repeat(ends, ends - starts); starts_of = np.repeat(starts, ends - starts)
    series_of = np.repeat(np.arange(len(starts)), ends - starts)
    atr, ema = LW.atr_ema(h, l, c, starts, ends)
    atrp = atr / c
    aq_cuts = np.nanpercentile(atrp[liq & np.isfinite(atrp)], [20, 40, 60, 80])
    R = {"tf": tf, "bars": int(len(c)), "series": int(len(starts)), "liquid_bars": int(liq.sum()),
         "atr_pct_quintile_cuts": [round(float(z) * 100, 2) for z in aq_cuts]}
    era_of = lambda bars: np.select([(year[bars] >= a) & (year[bars] <= b) for a, b in ERAS.values()], list(range(3)), -1)
    band_of = lambda bars: np.digitize(c[bars], [21, 89])
    aq_of = lambda bars: np.digitize(atrp[bars], aq_cuts)

    # ── pivots & grammar
    S, P, SD, T, PR, RN = LW.pivots(h, l, starts, ends)
    cb = P + 3; okp = liq[np.minimum(cb, len(c) - 1)] & (cb < ends_of[P])
    R["pivots"] = {LW.NAMES[t]: int(((T == t) & okp).sum()) for t in LW.NAMES}
    R["pivots_per_1000_bars"] = round(float(okp.sum()) / max(int(liq.sum()), 1) * 1000, 1)
    era_p = era_of(np.minimum(cb, len(c) - 1))
    G = {}
    for side, types in ((-1, (HL_, LL_, EQL_)), (1, (HH_, LH_, EQH_))):
        idx = np.flatnonzero(SD == side)
        cur = T[idx[:-1]]; nxt = T[idx[1:]]; same = S[idx[:-1]] == S[idx[1:]]; ok_t = okp[idx[1:]] & same
        e_t = era_p[idx[1:]]
        tm = {}
        for a_ in types:
            row = {}
            for b_ in types:
                row[LW.NAMES[b_]] = [share((nxt == b_), (cur == a_) & ok_t & (e_t == ei)) for ei in range(3)]
            tm[LW.NAMES[a_]] = row
        G["transition_" + ("lows" if side == -1 else "highs")] = tm
        # hazard: after k consecutive LL (HH), P(next low is HL) (next high is LH)
        run = RN[idx[:-1]]; first, second = (LL_, HL_) if side == -1 else (HH_, LH_)
        hz = {}
        for k in range(1, 8):
            base = ok_t & (cur == first) & ((run == k) if k < 7 else (run >= 7))
            hz[f"{k}{'+' if k == 7 else ''}"] = {"n": int(base.sum()), "turn_%": [share(nxt == second, base & (e_t == ei)) for ei in range(3)],
                                                "turn_%_all": share(nxt == second, base)}
        G["hazard_after_k_" + ("LL" if side == -1 else "HH")] = hz
        # chain continuation: after HL n (LH n), P(next low is HL again) (next high is LH again)
        cont = {}
        chain_t = HL_ if side == -1 else LH_
        for k in range(1, 11):
            base = ok_t & (cur == chain_t) & ((run == k) if k < 10 else (run >= 10))
            cont[f"{k}{'+' if k == 10 else ''}"] = {"n": int(base.sum()), "again_%": [share(nxt == chain_t, base & (e_t == ei)) for ei in range(3)],
                                                   "again_%_all": share(nxt == chain_t, base)}
        G["chain_continue_after_" + ("HLn" if side == -1 else "LHn")] = cont
    # structure state (last high type × last low type) on each pivot; transitions and mean bars in state
    st_code = np.zeros(len(S), np.int8); lastH = 0; lastL = 0; cur_s = -1
    for i in range(len(S)):
        if S[i] != cur_s:
            cur_s = S[i]; lastH = 0; lastL = 0
        if SD[i] == 1 and T[i] in (HH_, LH_):
            lastH = T[i]
        if SD[i] == -1 and T[i] in (HL_, LL_):
            lastL = T[i]
        st_code[i] = (1 if lastH == HH_ else 2 if lastH == LH_ else 0) * 3 + (1 if lastL == HL_ else 2 if lastL == LL_ else 0)
    SN = {4: "UP (HH+HL)", 8: "DOWN (LH+LL)", 5: "EXPAND (HH+LL)", 7: "CONTRACT (LH+HL)"}
    valid = np.isin(st_code, list(SN))
    trans = {}
    i0 = np.flatnonzero(valid[:-1] & valid[1:] & (S[:-1] == S[1:]) & okp[1:])
    for a_ in SN:
        base = st_code[i0] == a_
        trans[SN[a_]] = {SN[b_]: share(st_code[i0 + 1] == b_, base) for b_ in SN}
    occ = {SN[a_]: round(float(((st_code == a_) & okp).sum()) / max(int((valid & okp).sum()), 1) * 100, 1) for a_ in SN}
    G["state_transition_%"] = trans; G["state_share_%"] = occ
    R["grammar"] = G

    # ── legs (zigzag triples)
    ZS, ZP, ZD, ZR = LW.zigzag(S, P, SD, PR)
    Lg = LW.legs(o, h, l, c, v, atr, ends_of, ZS, ZP, ZD, ZR)
    a_bar = Lg[:, 1].astype(np.int64); cbar = Lg[:, 3].astype(np.int64)
    okL = liq[a_bar] & (Lg[:, 13] >= 0)
    era_L = era_of(cbar); band_L = band_of(a_bar); aq_L = aq_of(a_bar)
    R["legs_total"] = int(okL.sum())
    LEG = {}
    for dname, dval in (("up", 1), ("down", -1)):
        m = okL & (Lg[:, 0] == dval)
        sz = Lg[:, 4]; br = Lg[:, 5]; rt = Lg[:, 6]; t50 = Lg[:, 8]; hold = Lg[:, 13] == 1; hold_c = Lg[:, 14] == 1
        o_ = {"n": int(m.sum()),
              "leg1_size_atr_q": {q: r1(np.nanpercentile(sz[m], q)) for q in (10, 25, 50, 75, 90, 95, 99)},
              "leg1_bars_q": {q: r1(np.nanpercentile(br[m], q)) for q in (10, 25, 50, 75, 90)},
              "leg2_bars_q": {q: r1(np.nanpercentile(Lg[m, 7], q)) for q in (10, 25, 50, 75, 90)},
              "retr_q": {q: r1(np.nanpercentile(rt[m], q) * 100) for q in (10, 25, 50, 75, 90)},
              "retr_median_by_era": [r1(np.nanmedian(rt[m & (era_L == ei)]) * 100) for ei in range(3)],
              "start_holds_%_by_era": [share(hold, m & (era_L == ei)) for ei in range(3)],
              "end_holds_%_by_era": [share(hold_c, m & (era_L == ei)) for ei in range(3)]}
        # retracement histogram (2 % bins 0-150 %) + Fibonacci excess test
        hist, edges = np.histogram(np.clip(rt[m], 0, 1.4999), bins=75, range=(0, 1.5))
        o_["retr_hist_2pct"] = hist.tolist()
        fib = {}
        for fl in (0.382, 0.5, 0.618, 0.786, 1.0):
            at = np.abs(rt[m] - fl) <= 0.01; near = (np.abs(rt[m] - fl) > 0.01) & (np.abs(rt[m] - fl) <= 0.05)
            dens_at = at.sum() / 0.02; dens_near = near.sum() / 0.08
            fib[f"{fl}"] = r1(dens_at / dens_near, 3) if dens_near > 0 else None
        o_["fib_density_ratio_at_level_vs_±1-5%"] = fib
        # law surface: P(start holds | size × retracement)
        sb = np.digitize(sz, SIZE_BINS); rb = np.digitize(rt, RETR_BINS)
        surf = {}
        for si_, sl in enumerate(SIZE_LAB):
            surf[sl] = {rl: [share(hold, m & (sb == si_) & (rb == ri_) & (era_L == ei)) for ei in range(3)] for ri_, rl in enumerate(RETR_LAB)}
            surf[sl]["n"] = int((m & (sb == si_)).sum())
            surf[sl]["retr_median"] = r1(np.nanmedian(rt[m & (sb == si_)]) * 100)
        o_["hold_surface_size_x_retr"] = surf
        # speed law
        tb = np.where(t50 >= 99, 0, np.minimum(t50, 5)).astype(int)
        o_["hold_by_50pct_touch_bar"] = {lab: [share(hold, m & (tb == k_) & (era_L == ei)) for ei in range(3)]
                                         for k_, lab in enumerate(["never", "1", "2", "3", "4", "5+"])}
        o_["touch_bar_share_%"] = {lab: share(tb == k_, m) for k_, lab in enumerate(["never", "1", "2", "3", "4", "5+"])}
        # leg-1 bars, volume, climax, shape → retracement median and hold
        def by_q(x, nm, qs=5):
            fin = m & np.isfinite(x)
            if fin.sum() < 200:
                return None
            cuts = np.nanpercentile(x[fin], np.linspace(0, 100, qs + 1)[1:-1]); qb = np.digitize(x, cuts)
            return {"cuts": [r1(z, 2) for z in cuts],
                    "retr_median": [r1(np.nanmedian(rt[fin & (qb == k_)]) * 100) for k_ in range(qs)],
                    "hold_%_by_era": [[share(hold, fin & (qb == k_) & (era_L == ei)) for ei in range(3)] for k_ in range(qs)]}
        o_["by_leg1_bars"] = by_q(br, "bars"); o_["by_leg1_volume"] = by_q(Lg[:, 9], "vol"); o_["by_B_bar_volume"] = by_q(Lg[:, 10], "volB")
        o_["by_B_bar_wick"] = by_q(Lg[:, 11], "wick"); o_["by_shape_curvature"] = by_q(Lg[:, 12], "shape", 3)
        # within the big legs only (≥ 4 ATR): the same for size-controlled reading
        big = m & (sz >= 4)
        o_["big_legs_n"] = int(big.sum())
        o_["big_legs_by_shape"] = None
        fin = big & np.isfinite(Lg[:, 12])
        if fin.sum() > 300:
            cuts = np.nanpercentile(Lg[fin, 12], [33.3, 66.7]); qb = np.digitize(Lg[:, 12], cuts)
            o_["big_legs_by_shape"] = {"cuts": [r1(z, 2) for z in cuts], "retr_median": [r1(np.nanmedian(rt[fin & (qb == k_)]) * 100) for k_ in range(3)],
                                       "hold_%_by_era": [[share(hold, fin & (qb == k_) & (era_L == ei)) for ei in range(3)] for k_ in range(3)]}
        # stability by price band and ATR quintile
        o_["by_band"] = {bl: {"retr_median": r1(np.nanmedian(rt[m & (band_L == bi)]) * 100), "hold_%": share(hold, m & (band_L == bi)),
                              "n": int((m & (band_L == bi)).sum())} for bi, bl in enumerate(["<$21", "$21-89", "≥$89"])}
        o_["by_atr_quintile"] = {f"Q{qi + 1}": {"retr_median": r1(np.nanmedian(rt[m & (aq_L == qi)]) * 100), "hold_%": share(hold, m & (aq_L == qi)),
                                               "size_median": r1(np.nanmedian(sz[m & (aq_L == qi)]))} for qi in range(5)}
        # character vs episode: ICC of the retracement and of hold at the ticker level
        ser = series_of[a_bar]
        tick = A["series_ticker"][ser]
        icc = {}
        for nm, y in (("retracement", rt), ("start_holds", hold.astype(float))):
            msk = m & np.isfinite(y)
            if msk.sum() < 1000:
                continue
            tk_u, inv = np.unique(tick[msk], return_inverse=True)
            cnt = np.bincount(inv); sm = np.bincount(inv, y[msk]); ss = np.bincount(inv, y[msk] ** 2)
            keep = cnt >= 20
            if keep.sum() < 30:
                continue
            mean_i = sm[keep] / cnt[keep]; var_i = ss[keep] / cnt[keep] - mean_i ** 2
            within = np.mean(var_i); between = max(np.var(mean_i) - np.mean(var_i / cnt[keep]), 0.0)
            icc[nm] = {"icc_%": r1(between / (between + within) * 100), "tickers": int(keep.sum())}
        o_["character_vs_episode_ICC"] = icc
        # pre-structure before big legs (top 5 % size) vs all legs of this direction
        if dname == "up":
            big5 = m & (sz >= np.nanpercentile(sz[m], 95))
            lo_c, hi_c = LW.prestate(S, P, SD, T, starts, a_bar, ser)
            pre = {}
            for nm, code in (("last3_lows", lo_c), ("last3_highs", hi_c)):
                u, cnt_all = np.unique(code[m], return_counts=True)
                ub, cnt_big = np.unique(code[big5], return_counts=True)
                dall = dict(zip(u, cnt_all)); dbig = dict(zip(ub, cnt_big))
                tot_a = m.sum(); tot_b = big5.sum()
                rows = []
                for key in u:
                    na = dall.get(key, 0); nb = dbig.get(key, 0)
                    if na < 200:
                        continue
                    rows.append({"seq": LW.decode3(int(key)), "share_all_%": r1(na / tot_a * 100), "share_big_%": r1(nb / tot_b * 100),
                                 "lift": r1((nb / tot_b) / (na / tot_a), 2)})
                pre[nm] = sorted(rows, key=lambda z: -(z["share_big_%"] or 0))[:12]
            rng40, tests = base_feats(h, l, atr, a_bar, starts_of[a_bar])
            pre["range40_atr_median"] = {"big": r1(np.nanmedian(rng40[big5])), "all": r1(np.nanmedian(rng40[m]))}
            pre["equal_low_tests_60_median"] = {"big": r1(np.nanmedian(tests[big5])), "all": r1(np.nanmedian(tests[m]))}
            pre["big_threshold_atr"] = r1(np.nanpercentile(sz[m], 95))
            o_["pre_structure_big5"] = pre
        LEG[dname] = o_
    R["legs"] = LEG

    # ── extension / give-back law
    EXT = {}
    for X in (2.0, 3.0, 4.0, 6.0, 8.0):
        E = LW.extension(o, h, l, c, v, atr, ema, liq, starts, ends, X)
        if len(E) < 50:
            EXT[f"{X:g}"] = {"n": int(len(E))}; continue
        eb = E[:, 0].astype(np.int64); era_e = era_of(eb)
        EXT[f"{X:g}"] = {"n": int(len(E)), "per_1000_liquid_bars": r1(len(E) / liq.sum() * 1000, 2),
                         "giveback_q": {q: r1(np.nanpercentile(E[:, 1], q) * 100) for q in (25, 50, 75, 90)},
                         "giveback_median_by_era": [r1(np.nanmedian(E[era_e == ei, 1]) * 100) for ei in range(3)],
                         "back_to_ema50_%_by_era": [share(E[:, 2] == 1, era_e == ei) for ei in range(3)],
                         "blowoff_share_%": share(E[:, 3] == 1, np.ones(len(E), bool)),
                         "giveback_median_blowoff_vs_not": [r1(np.nanmedian(E[E[:, 3] == 1, 1]) * 100), r1(np.nanmedian(E[E[:, 3] == 0, 1]) * 100)]}
    R["extension"] = EXT
    return R


HL_, LL_, EQL_, HH_, LH_, EQH_ = LW.HL, LW.LL, LW.EQL, LW.HH, LW.LH, LW.EQH
