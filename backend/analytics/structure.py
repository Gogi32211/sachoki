"""🏗️ Structure layer v1 — the OBSERVABLE chart vocabulary (user's glossary 2026-11-06, sections 1-4 and 6) on every lake row,
causal: everything at row t uses bars ≤ t only. Interpretations (accumulation, spring-as-Wyckoff, SMC …) are NOT computed here —
they are combinations of these words, named later.

Swings: a pivot high at p = high[p] > the 3 bars before AND >= the 3 bars after; it becomes KNOWN on bar p+3 (confirmation bar)
— never stamped on p (pivot-stamp lookahead, feedback-pivot-stamp-lookahead). Same for lows.
Per row (arrays in analytics_lake/structure/, aligned to the atom-store rows; ages = bars since the event, −1 = never, cap 250):
  struct        0 none · 1 bullish (HH+HL) · 2 bearish (LH+LL) · 3 contracting (LH+HL) · 4 expanding (HH+LL) — last two swings each side
  age_hh / age_hl / age_lh / age_ll   a swing of that kind confirmed this many bars ago
  eqh / eql     the last two swing highs / lows within 0.25 ATR
  age_bos_up / age_bos_dn             close crossed the last swing high / low WITH the structure (bull / bear)
  age_choch_up / age_choch_dn         … AGAINST it (first break of a bearish / bullish structure)
  age_lose_pl   close below the protected low (last swing low) inside a bullish structure
  leg_dir, leg_atr, leg_bars, leg_eff  current leg from the last confirmed pivot: direction, size in ATR, length, efficiency
                                       (|net| / Σ|Δclose|); impulse = eff ≥ 0.6 and |size| ≥ 2 ATR (impulse ±1)
  retr          retracement of the last completed swing leg by the current close (0 = none, 1 = fully retraced)
  rpos20, rwid20, compress            position in the prior 20-bar range, its width in ATR, width20 / width60
  coil          contracting structure AND compress ≤ 0.6
  age_bo / age_bd                     close beyond the prior 20-bar high / low (breakout / breakdown)
  age_retest    after a breakout (≤ 10 bars): low within 0.5 ATR of the broken level and close above it (retest held)
  age_fake_up / age_fake_dn           breakout that closed back inside within 5 bars / breakdown that closed back (bear trap)
  age_spring    low under the last swing low and close back above it (undercut & reclaim); age_upthrust the mirror
  age_rc20 / age_rc50                 close back above EMA20 / EMA50 after ≥ 3 closes below (reclaim)
  volr          volume / mean of the 20 prior; age_climax (volr ≥ 3 and range ≥ 2 ATR); age_churn (volr ≥ 2, body ≤ 0.3 ATR,
                range ≤ 1.2 ATR — effort without result); vdry (mean volume of 5 bars / 20 prior ≤ 0.7); legvol (mean volume of the
                current leg / the previous leg); age_hvbo (breakout with volr ≥ 1.5)
usage: backend/.venv/bin/python -m analytics.structure build"""
import os, sys, json, time
import numpy as np
from numba import njit
from . import paths

OUT = os.path.join(paths.LAKE, "structure")
AGES = ["age_hh", "age_hl", "age_lh", "age_ll", "age_bos_up", "age_bos_dn", "age_choch_up", "age_choch_dn", "age_lose_pl", "age_bo", "age_bd",
        "age_retest", "age_fake_up", "age_fake_dn", "age_spring", "age_upthrust", "age_rc20", "age_rc50", "age_climax", "age_churn", "age_hvbo"]
CATS = ["struct", "eqh", "eql", "leg_dir", "impulse", "coil", "vdry"]
FLTS = ["leg_atr", "leg_bars", "leg_eff", "retr", "rpos20", "rwid20", "compress", "volr", "legvol"]
CAP = 250


@njit(cache=True)
def _kernel(o, h, l, c, v, atr, starts, ends, AG, CT, FL):
    nA = AG.shape[0]
    for ci in range(len(starts)):
        s, e = starts[ci], ends[ci]
        last = np.full(nA, -1, np.int64)                       # bar index of the last event per age slot
        sh1 = np.nan; sh2 = np.nan; sl1 = np.nan; sl2 = np.nan; ish1 = -1; isl1 = -1
        pv_i = -1; pv_p = np.nan; pv_dir = 0; prev_leg_vol = np.nan
        e20 = c[s]; e50 = c[s]; below20 = 0; below50 = 0
        bo_lvl = np.nan; bo_i = -1; bd_lvl = np.nan; bd_i = -1
        for t in range(s, e):
            a = atr[t] if atr[t] > 0 else np.nan
            k20 = 2.0 / 21.0; k50 = 2.0 / 51.0
            if t > s:
                e20 = e20 + k20 * (c[t] - e20); e50 = e50 + k50 * (c[t] - e50)
            # ── confirm pivots at p = t-3 ──
            p = t - 3
            if p - 3 >= s:
                isH = True; isL = True
                for j in range(p - 3, p):
                    if h[j] >= h[p]: isH = False
                    if l[j] <= l[p]: isL = False
                for j in range(p + 1, t + 1):
                    if h[j] > h[p]: isH = False
                    if l[j] < l[p]: isL = False
                if isH:
                    if sh1 == sh1:
                        last[0 if h[p] > sh1 else 2] = t           # HH / LH
                    sh2 = sh1; sh1 = h[p]; ish1 = p
                    if pv_i >= 0:
                        lv = 0.0; n_ = 0
                        for j in range(pv_i, p + 1): lv += v[j]; n_ += 1
                        prev_leg_vol = lv / max(n_, 1)
                    pv_i = p; pv_p = h[p]; pv_dir = -1
                if isL:
                    if sl1 == sl1:
                        last[1 if l[p] > sl1 else 3] = t           # HL / LL
                    sl2 = sl1; sl1 = l[p]; isl1 = p
                    if pv_i >= 0:
                        lv = 0.0; n_ = 0
                        for j in range(pv_i, p + 1): lv += v[j]; n_ += 1
                        prev_leg_vol = lv / max(n_, 1)
                    pv_i = p; pv_p = l[p]; pv_dir = 1
            # ── structure ──
            st = 0
            if sh1 == sh1 and sh2 == sh2 and sl1 == sl1 and sl2 == sl2:
                hh = sh1 > sh2; hl = sl1 > sl2
                st = 1 if (hh and hl) else 2 if ((not hh) and (not hl)) else 3 if ((not hh) and hl) else 4
            CT[0, t] = st
            CT[1, t] = 1 if (sh1 == sh1 and sh2 == sh2 and a == a and abs(sh1 - sh2) <= 0.25 * a) else 0
            CT[2, t] = 1 if (sl1 == sl1 and sl2 == sl2 and a == a and abs(sl1 - sl2) <= 0.25 * a) else 0
            # ── BOS / CHoCH / protected low ──
            if t > s and sh1 == sh1 and c[t] > sh1 and c[t - 1] <= sh1:
                last[4 if st == 1 else 6 if st == 2 else 4] = t
            if t > s and sl1 == sl1 and c[t] < sl1 and c[t - 1] >= sl1:
                last[5 if st == 2 else 7 if st == 1 else 5] = t
                if st == 1: last[8] = t
            # ── leg ──
            if pv_i >= 0 and a == a:
                net = c[t] - pv_p; path = 0.0
                for j in range(pv_i + 1, t + 1): path += abs(c[j] - c[j - 1])
                eff = abs(c[t] - c[pv_i]) / path if path > 0 else 0.0
                CT[3, t] = 1 if net > 0 else -1
                FL[0, t] = net / a; FL[1, t] = t - pv_i; FL[2, t] = eff
                CT[4, t] = (1 if net > 0 else -1) if (eff >= 0.6 and abs(net) >= 2 * a) else 0
                lv = 0.0
                for j in range(pv_i + 1, t + 1): lv += v[j]
                FL[8, t] = (lv / max(t - pv_i, 1)) / prev_leg_vol if prev_leg_vol == prev_leg_vol and prev_leg_vol > 0 else np.nan
            # retracement of the last completed swing leg
            if ish1 >= 0 and isl1 >= 0 and sh1 > sl1:
                FL[3, t] = (sh1 - c[t]) / (sh1 - sl1) if ish1 > isl1 else (c[t] - sl1) / (sh1 - sl1)
            # ── range / compression ──
            if t - 20 >= s and a == a:
                hi20 = -1e18; lo20 = 1e18
                for j in range(t - 20, t):
                    if h[j] > hi20: hi20 = h[j]
                    if l[j] < lo20: lo20 = l[j]
                FL[4, t] = (c[t] - lo20) / (hi20 - lo20) if hi20 > lo20 else 0.5
                FL[5, t] = (hi20 - lo20) / a
                if t - 60 >= s:
                    hi60 = -1e18; lo60 = 1e18
                    for j in range(t - 60, t):
                        if h[j] > hi60: hi60 = h[j]
                        if l[j] < lo60: lo60 = l[j]
                    FL[6, t] = (hi20 - lo20) / (hi60 - lo60) if hi60 > lo60 else np.nan
                    CT[5, t] = 1 if (st == 3 and FL[6, t] <= 0.6) else 0
                # breakout / breakdown, retest, fakeouts
                if c[t] > hi20 and c[t - 1] <= hi20:
                    last[9] = t; bo_lvl = hi20; bo_i = t
                if c[t] < lo20 and c[t - 1] >= lo20:
                    last[10] = t; bd_lvl = lo20; bd_i = t
            if bo_i >= 0 and 0 < t - bo_i <= 10 and a == a and l[t] <= bo_lvl + 0.5 * a and c[t] > bo_lvl:
                last[11] = t
            if bo_i >= 0 and 0 < t - bo_i <= 5 and c[t] < bo_lvl:
                last[12] = t; bo_i = -1
            if bd_i >= 0 and 0 < t - bd_i <= 5 and c[t] > bd_lvl:
                last[13] = t; bd_i = -1
            # spring / upthrust on the last swing levels
            if sl1 == sl1 and l[t] < sl1 and c[t] > sl1: last[14] = t
            if sh1 == sh1 and h[t] > sh1 and c[t] < sh1: last[15] = t
            # EMA reclaims
            if c[t] > e20 and below20 >= 3: last[16] = t
            if c[t] > e50 and below50 >= 3: last[17] = t
            below20 = below20 + 1 if c[t] < e20 else 0; below50 = below50 + 1 if c[t] < e50 else 0
            # volume
            if t - 20 >= s and a == a:
                mv = 0.0
                for j in range(t - 20, t): mv += v[j]
                mv /= 20.0
                vr = v[t] / mv if mv > 0 else np.nan
                FL[7, t] = vr
                m5 = 0.0
                for j in range(t - 4, t + 1): m5 += v[j]
                CT[6, t] = 1 if (mv > 0 and m5 / 5.0 / mv <= 0.7) else 0
                if vr == vr:
                    if vr >= 3 and h[t] - l[t] >= 2 * a: last[18] = t
                    if vr >= 2 and abs(c[t] - o[t]) <= 0.3 * a and h[t] - l[t] <= 1.2 * a: last[19] = t
                    if last[9] == t and vr >= 1.5: last[20] = t
            for k in range(nA):
                AG[k, t] = -1 if last[k] < 0 else min(t - last[k], 250)


def build(log=print):
    import pyarrow.parquet as pq
    from .engine import Store
    t0 = time.time(); st = Store.get(); os.makedirs(OUT, exist_ok=True)
    T = pq.read_table(paths.BARS, columns=["open", "high", "low", "close", "volume", "atr_14"])
    o, h, l, c, v, atr = (T.column(x).to_numpy().astype(np.float64) for x in ("open", "high", "low", "close", "volume", "atr_14")); del T
    n = len(c); assert n == st.N, (n, st.N)
    tid = np.asarray(st.tid); starts = np.flatnonzero(np.r_[True, tid[1:] != tid[:-1]]).astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
    log(f"rows {n:,} chains {len(starts):,} · kernel")
    AG = np.full((len(AGES), n), -1, np.int16); CT = np.zeros((len(CATS), n), np.int8); FL = np.full((len(FLTS), n), np.nan, np.float32)
    _kernel(o, h, l, c, v, atr, starts, ends, AG, CT, FL)
    def put(k, arr):                                                           # atomic: the backend mmaps these files while serving
        tmp = os.path.join(OUT, f".{k}.tmp.npy"); np.save(tmp, arr); os.replace(tmp, os.path.join(OUT, f"{k}.npy"))
    for i, k in enumerate(AGES): put(k, AG[i])
    for i, k in enumerate(CATS): put(k, CT[i])
    for i, k in enumerate(FLTS): put(k, np.clip(FL[i], -6e4, 6e4).astype(np.float16))
    census = {"rows": int(n), "built": st.built, "secs": round(time.time() - t0, 1),
              "struct": {str(k): round(float((CT[0] == k).mean()), 4) for k in range(5)},
              "event_rate_age0": {k: round(float((AG[i] == 0).mean()), 5) for i, k in enumerate(AGES)},
              "impulse": {str(k): round(float((CT[4] == k).mean()), 4) for k in (-1, 0, 1)}, "coil": round(float(CT[5].mean()), 4), "vdry": round(float(CT[6].mean()), 4)}
    tmp = os.path.join(OUT, ".census.tmp.json"); json.dump(census, open(tmp, "w"), indent=1); os.replace(tmp, os.path.join(OUT, "census.json"))  # last: readers check its stamp
    log(json.dumps(census, indent=1))
    return census


def load(name):
    return np.load(os.path.join(OUT, f"{name}.npy"), mmap_mode="r")


if __name__ == "__main__":
    if sys.argv[1:] == ["build"]:
        build()
