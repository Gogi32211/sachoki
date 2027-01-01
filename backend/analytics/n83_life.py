"""L8.3 — the life of a move: how long an up-leg lives, when it ends, what shape its path has (user 2026-11-05, L8 motion lab).

Leg (neutral, on purpose the logic of our own exit): STARTS on a close at a new 20-bar high (eligible bar, not already in a leg);
the running highest close M is tracked; the leg ENDS on the first close < M − 3·ATR14 (a chandelier exit), or is CENSORED at the
chain's end / the data end / 250 bars. Computed per chain with numba, causal at every bar.
  survival     Kaplan-Meier S(d) = P(leg still alive after d bars), censored legs handled, by start segment (price band,
               ATR quintile, RS, SPY state) and by era (2004-12 · 2013-22 · 2023-26)
  hold table   for legs alive at age a ∈ {5,10,20,40,60,100} with gain g (bucketed): P(alive 20 bars later), the median raw
               20-bar forward return and the mean cell-excess A_h20 from that bar — "should I still hold?" as a property
  shape        peak gain, gain at the end, share of the peak given back at the end, days from peak to end
Output lake/motion/life.json."""
import os, sys, json, time
import numpy as np, pandas as pd
from numba import njit
from . import paths

OUT = os.path.join(paths.LAKE, "motion"); AGES = (5, 10, 20, 40, 60, 100)
GB = [(-1.0, 0.0, "< 0 %"), (0.0, 0.10, "0-10 %"), (0.10, 0.25, "10-25 %"), (0.25, 0.50, "25-50 %"), (0.50, 99.0, "> 50 %")]


@njit(cache=True)
def _legs(tid, c, atr, elig, cap):
    n = len(c); starts = []; ends = []; cens = []; peaks = []; pk_at = []
    i = 0
    while i < n:
        if i >= 20 and elig[i] and tid[i - 20] == tid[i]:
            hi = c[i - 20]
            for k in range(i - 19, i):
                if c[k] > hi:
                    hi = c[k]
            if c[i] > hi and atr[i] > 0:
                M = c[i]; pa = i; j = i + 1; done = False
                while j < n and tid[j] == tid[i] and j - i <= cap:
                    if c[j] > M:
                        M = c[j]; pa = j
                    if atr[j] > 0 and c[j] < M - 3.0 * atr[j]:
                        done = True
                        break
                    j += 1
                if not done:
                    j = j - 1
                starts.append(i); ends.append(j); cens.append(0 if done else 1); peaks.append(M); pk_at.append(pa)
                i = j + 1
                continue
        i += 1
    return np.array(starts), np.array(ends), np.array(cens), np.array(peaks), np.array(pk_at)


def _km(dur, cens, tmax=250):
    dur = np.asarray(dur); ev = 1 - np.asarray(cens); S = []; s = 1.0
    at_risk = np.bincount(np.minimum(dur, tmax + 1), minlength=tmax + 2)[::-1].cumsum()[::-1]
    dth = np.bincount(np.minimum(dur[ev == 1], tmax + 1), minlength=tmax + 2)
    for d in range(1, tmax + 1):
        if at_risk[d] > 0:
            s *= 1 - dth[d] / at_risk[d]
        S.append(round(float(s), 4))
    return S


def build(log=print):
    from .engine import Store
    t0 = time.time(); st = Store.get(); N = st.N; days = st.days; D = len(days)
    day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid).astype(np.int64)
    B = pd.read_parquet(paths.BARS, columns=["close", "atr_14"]); c = B.close.to_numpy(float); atr = np.nan_to_num(B.atr_14.to_numpy(float)); del B
    elig = np.asarray(st.elig)
    s, e, cz, pk, pa = _legs(tid, c, atr, elig, 250)
    dur = e - s; gain_end = c[e] / c[s] - 1; peak = pk / c[s] - 1
    log(f"L8.3 legs {len(s):,} · censored {cz.mean():.1%}", f"[{time.time()-t0:.0f}s]")
    yr = np.array([int(d[:4]) for d in days])[day[s]]
    era = np.where(yr <= 2012, "2004-12", np.where(yr <= 2022, "2013-22", "2023-26"))
    seg = {"band": (np.asarray(st.dense_arr("C:band"))[s], ["<$21", "$21-89", "≥$89"]),
           "atrq": (np.asarray(st.dense_arr("C:atrq"))[s], [f"ATR q{i + 1}" for i in range(5)]),
           "rs": (np.asarray(st.dense_arr("C:rs"))[s], ["RS დაკარგული", "RS intact"]),
           "spy": (np.asarray(st.dense_arr("C:spy"))[s], ["SPY↑ მშვიდი", "SPY↑ ვოლატ.", "SPY↓ მშვიდი", "SPY↓ ვოლატ."])}
    surv = {"all": {E_: _km(dur[era == E_], cz[era == E_]) for E_ in ("2004-12", "2013-22", "2023-26")}}
    for k, (v, labels) in seg.items():
        surv[k] = {labels[i]: _km(dur[(v == i) & (era != "2023-26")], cz[(v == i) & (era != "2023-26")]) for i in range(len(labels)) if ((v == i) & (era != "2023-26")).sum() > 500}
    med = {k: {lab: next((d + 1 for d, x in enumerate(S) if x <= 0.5), None) for lab, S in v.items()} for k, v in surv.items()}
    # hold table: legs alive at age a with gain bucket g
    A20 = np.asarray(st.Akind["h20"], np.float64); M20 = np.asarray(st.Mkind["h20"])
    hold = {}
    for E_ in ("2004-12", "2013-22", "2023-26"):
        tab = []
        for a in AGES:
            alive = (dur > a) & (era == E_)                                  # still in the leg at bar s + a
            r = s[alive] + a; g = c[r] / c[s[alive]] - 1; still = (dur[alive] > a + 20) | ((cz[alive] == 1) & (dur[alive] >= a + 20))
            same = (r + 20 < N); same[same] = tid[r[same] + 20] == tid[r[same]]
            f20 = np.where(same, c[np.minimum(r + 20, N - 1)] / c[r] - 1, np.nan)
            a20 = np.where((M20[r] >= 0) & (M20[r] <= D - 1), A20[r], np.nan)
            for lo, hi, lab in GB:
                m = (g >= lo) & (g < hi)
                if m.sum() < 200:
                    continue
                tab.append({"age": a, "gain": lab, "n": int(m.sum()), "p_alive_20_more": round(float(still[m].mean()), 3),
                            "fwd20_median_pct": round(float(np.nanmedian(f20[m]) * 100), 2), "A_h20_mean": round(float(np.nanmean(a20[m])), 3)})
        hold[E_] = tab
    done = cz == 0
    shape = {"legs": int(len(s)), "median_life": int(np.median(dur[done])), "peak_gain_median_pct": round(float(np.median(peak[done]) * 100), 1),
             "end_gain_median_pct": round(float(np.median(gain_end[done]) * 100), 1),
             "gave_back_of_peak_median_pct": round(float(np.median(np.where(peak[done] > 0, (peak[done] - gain_end[done]) / peak[done], np.nan)[peak[done] > 0]) * 100), 1),
             "bars_peak_to_end_median": int(np.median((e - pa)[done])),
             "share_end_below_start_pct": round(float((gain_end[done] < 0).mean() * 100), 1)}
    res = {"built": time.strftime("%FT%T"), "definition": "start: close at a new 20-bar high (eligible); end: close < highest close since start − 3·ATR14; censored at chain / data end or 250 bars",
           "shape": shape, "survival": surv, "median_life": med, "hold": hold}
    os.makedirs(OUT, exist_ok=True); json.dump(res, open(os.path.join(OUT, "life.json"), "w"), ensure_ascii=False)
    log("L8.3 done", shape, f"[{time.time()-t0:.0f}s]")


def read():
    p = os.path.join(OUT, "life.json")
    return json.load(open(p)) if os.path.exists(p) else None


if __name__ == "__main__":
    from analytics.weekly import due
    a = sys.argv[1:]
    if a and a[0] == "--weekly" and not due():
        print("L8.3: weekly — skipped"); sys.exit(0)
    build(); sys.exit(0)
