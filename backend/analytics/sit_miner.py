"""⛏⭐ Situation miner (user 2026-11-08: "Senaxulebshi rac gvaqvs situaciebi, Semezlos arCeva ramodenimes an yvelasi da mere davacher
minings da mitxras sauketeso kombinaciebi 120 baris manzilze"). Descriptive — the ⛏ bar miner's measuring rules.

Input: the user picks saved ⭐ situations (favourites of kind 'situation', analytics/saved.py). A situation is "on" at bar t when ALL its
observable words hold (word@lag = the word on bar t-lag of the same chain; analytics/words.mask, causal structure layer).
For every chain the miner keeps, per situation, the number of bars since it was last on (0 = on this bar).
Combinations, the last situation always ON the entry bar t (entry next open, outcome = the chosen horizon's A):
  single      A on t
  same bar    A and B on t
  sequence    A on t-k (1 ≤ k ≤ W), then B on t — reported for any k ≤ W and per lag band 1-5 / 6-20 / 21-60 / 61-W
  triple      A and B each on within the last W bars (1 ≤ k ≤ W), then C on t
Scored like the ⛏ bar miner: A_<horizon> (excess vs the same date × price band × ATR-quintile cell), day-mean ± day-cluster 95 % CI
on the SELECTION window, shown again on the CHECK window the ranking never saw (purged by the horizon at the seam). A combination
needs ≥ 300 bars on ≥ 100 days in the selection window. Extra on the top list: medians, years with the sign, top-20 tickers removed
(check), and (top 10) a daily Fama-MacBeth on the check window with dip-profile controls (dd60 / ret60 / RSI / band / ATR quintile).
Honesty line: how many combinations were measured, the select→check rank correlation over all of them, and the mean CHECK of the
top list vs all — the best of thousands is always inflated on the window it was picked on."""
import json, os, time, itertools
import numpy as np
from numba import njit
from . import paths

MIN_N, MIN_DAYS, TOP, WORST = 300, 100, 20, 10
BANDS = ((1, 5), (6, 20), (21, 60), (61, 250))
PURGE = {"h5": 6, "h10": 11, "h20": 21, "book60": 61}


@njit(cache=True)
def _age(on, tid, cap):
    n = len(on); out = np.empty(n, np.int16); a = cap
    for i in range(n):
        if i == 0 or tid[i] != tid[i - 1]:
            a = cap
        if on[i]:
            a = 0
        elif a < cap:
            a += 1
        out[i] = a
    return out


def _situation_on(st, words, tid):
    from .words import mask
    N = st.N; ix = np.arange(N, dtype=np.int64); on = np.ones(N, bool)
    for w in words:
        m = mask(w["id"], ix); L = int(w.get("lag") or 0)
        if L:
            sh = np.zeros(N, bool); sh[L:] = m[:-L] & (tid[L:] == tid[:-L]); m = sh
        on &= m
    return on


def _label(f):
    return " ∧ ".join(f"{w.get('emoji', '')} {w.get('ka', w['id'])}" + (f" @~{w['lag']}დ" if w.get("lag") else "") for w in f.get("words") or [])


def mine(sids, window=120, mode="20y", horizon="book60", log=None, stop=None, as_of=None):
    from .engine import Store
    from .bar_miner import MODES, Cancelled
    from .saved import favourites
    t0 = time.time()

    def say(p, m):
        if stop is not None and stop.is_set():
            raise Cancelled()
        if log:
            log(p, f"[{time.time() - t0:5.1f}s] {m}")
    W = int(min(max(int(window), 2), 250)); horizon = horizon if horizon in PURGE else "book60"
    favs = {f["id"]: f for f in favourites() if f.get("kind") == "situation"}
    sids = [s for s in (sids or list(favs)) if s in favs]
    if not sids:
        return {"error": "შენახული სიტუაცია არ არის არჩეული"}
    st = Store.get(); days = st.days; (s_lo, s_hi), (c_lo, _) = MODES[mode]; as_of = as_of or time.strftime("%Y-%m-%d")
    aod = int(np.searchsorted(days, as_of, side="right") - 1); dlo = int(np.searchsorted(days, s_lo))
    dmid = int(np.searchsorted(days, s_hi, side="right") - 1) - PURGE[horizon]; dcut = int(np.searchsorted(days, c_lo))
    tid = np.asarray(st.tid)
    say(3, f"{len(sids)} სიტუაცია · ფანჯარა {W} ბარი · {'2021+' if mode == '2021' else '20 წელი'} · {horizon}")
    age = {}
    for i, s in enumerate(sids):
        say(5 + 35 * i // len(sids), f"{s}: {_label(favs[s])}")
        age[s] = _age(_situation_on(st, favs[s]["words"], tid), tid, W + 1)
    A_all = np.asarray(st.Akind[horizon], np.float64); M_all = np.asarray(st.Mkind[horizon])
    E = np.flatnonzero(np.asarray(st.elig) & np.isfinite(A_all) & (M_all >= 0) & (M_all <= aod)).astype(np.int64)
    dd = np.asarray(st.day[E]).astype(np.int64); keep = (dd >= dlo) & (dd <= aod); E, dd = E[keep], dd[keep]
    win = np.full(len(E), -1, np.int8); win[dd <= dmid] = 0; win[dd >= dcut] = 1
    A = A_all[E]; TE = tid[E]; YR = np.array([int(x[:4]) for x in days], np.int16)[dd]
    ag = {s: age[s][E] for s in sids}; on = {s: ag[s] == 0 for s in sids}
    nd = len(days)

    def cell(m, w):
        mm = m & (win == w); n = int(mm.sum())
        if n < 2:
            return None
        cnt = np.bincount(dd[mm], minlength=nd); sm = np.bincount(dd[mm], A[mm], minlength=nd); k = cnt > 0
        s = sm[k] / cnt[k]; se = s.std(ddof=1) / np.sqrt(len(s)) if len(s) > 1 else np.nan
        return {"n": n, "days": int(k.sum()), "day_mean": round(float(s.mean()), 3), "ci": [round(float(s.mean() - 1.96 * se), 3), round(float(s.mean() + 1.96 * se), 3)],
                "median": round(float(np.median(A[mm])), 3), "win": round(float((A[mm] > 0).mean() * 100), 1), "tickers": int(len(np.unique(TE[mm])))}

    rows = []

    def add(kind, parts, m, lag=None):
        sel = cell(m, 0)
        if not sel or sel["n"] < MIN_N or sel["days"] < MIN_DAYS:
            return
        rows.append({"kind": kind, "parts": parts, "lag": lag, "select": sel, "check": cell(m, 1), "_m": m})

    say(42, "ერთეულები და ერთ ბარზე წყვილები")
    for a in sids:
        add("single", [a], on[a])
    for a, b in itertools.combinations(sids, 2):
        add("same", [a, b], on[a] & on[b])
    say(52, f"თანმიმდევრობები A → B (≤ {W} ბარი, ლაგის ზოლებით)")
    bands = [(lo, min(hi, W)) for lo, hi in BANDS if lo <= W]
    for a, b in itertools.permutations(sids, 2):
        ga = ag[a]; base = on[b] & (ga >= 1)
        add("seq", [a, b], base & (ga <= W), f"1-{W}")
        for lo, hi in bands:
            add("seq", [a, b], base & (ga >= lo) & (ga <= hi), f"{lo}-{hi}")
    say(68, f"სამეულები (A, B ≤ {W} ბარში) → C")
    for c in sids:
        oc = on[c]
        for a, b in itertools.combinations([s for s in sids if s != c], 2):
            if stop is not None and stop.is_set():
                raise Cancelled()
            add("triple", [a, b, c], oc & (ag[a] >= 1) & (ag[a] <= W) & (ag[b] >= 1) & (ag[b] <= W))
    tested = len(rows)
    if not tested:
        return {"error": f"არც ერთ კომბინაციას არ აქვს ≥ {MIN_N} ბარი ≥ {MIN_DAYS} დღეზე არჩევის ფანჯარაში"}
    say(84, f"{tested} კომბინაცია გაიზომა · დამატებითი შემოწმებები საუკეთესოებზე")
    R = sorted(rows, key=lambda r: -r["select"]["day_mean"])
    sm = np.array([r["select"]["day_mean"] for r in R]); cm = np.array([(r["check"] or {}).get("day_mean", np.nan) for r in R]); ok = np.isfinite(cm)
    rho = float(np.corrcoef(np.argsort(np.argsort(sm[ok])), np.argsort(np.argsort(cm[ok])))[0, 1]) if ok.sum() > 3 else None
    fm = None

    def extra(r, do_fmb=True):
        nonlocal fm
        m = r["_m"]; yr = {}
        for y in np.unique(YR[m & (win >= 0)]):
            yr[int(y)] = float(A[m & (YR == y)].mean())
        r["years_pos"] = f"{sum(v > 0 for v in yr.values())}/{len(yr)}"
        mc = m & (win == 1)
        if mc.sum() >= 30:
            tk = np.unique(TE[mc]); s = np.bincount(np.searchsorted(tk, TE[mc]), A[mc]); tops = tk[np.argsort(-s)[:20]]
            k = mc & ~np.isin(TE, tops); r["top20_out_check"] = round(float(A[k].mean()), 3) if k.any() else None
            try:
                if not do_fmb:
                    raise StopIteration
                import sys
                sys.path.insert(0, os.path.join(os.path.dirname(paths.__file__), "..", "..", "research_out", "protocol_v2"))
                from stats2 import fmb, dummies
                if fm is None:
                    fm = np.flatnonzero((win == 1) & (np.random.default_rng(20261124).random(len(E)) < 0.05))
                ix = np.union1d(fm, np.flatnonzero(mc))
                C = np.hstack([dummies(np.asarray(st.dense_arr(n_))[E[ix]]) for n_ in ("P:dd60", "P:ret60", "P:rsi", "C:band", "C:atrq")])
                f, _, _ = fmb(A[ix], dd[ix], m[ix].astype(np.float32), C, np.ones(len(ix), bool), min_rows=30, lag=PURGE[horizon] - 1)
                r["fmb_check"] = f.get("all")
            except StopIteration:
                pass
            except Exception as e:
                r["fmb_check"] = {"error": str(e)[:80]}
        return r

    top = [extra(r, i < 10) for i, r in enumerate(R[:TOP])]; worst = [extra(r, False) for r in R[-WORST:][::-1]] if len(R) > TOP else []
    lab = {s: {"label": _label(favs[s]), "name": favs[s].get("name", s), "on_share": round(float(on[s].mean() * 100), 3)} for s in sids}
    clean = lambda rs: [{k: v for k, v in r.items() if k != "_m"} for r in rs]
    say(98, "მზადაა")
    return {"mode": mode, "horizon": horizon, "window": W, "situations": lab, "windows": {"select": [s_lo, s_hi], "check": [c_lo, as_of]},
            "tested": tested, "rank_rho": round(rho, 3) if rho is not None else None,
            "top_check_mean": round(float(np.nanmean(cm[:TOP])), 3), "all_check_mean": round(float(np.nanmean(cm)), 3),
            "best": clean(top), "worst": clean(worst), "secs": round(time.time() - t0, 1),
            "label": "descriptive — situations are observable structure known at t; only the CHECK window is evidence; a candidate goes on via candidate-audit → sealed study"}
