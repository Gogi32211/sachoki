"""L8.4 — market regime transitions: which state the whole market is in, how it moves between states, and what each state means
for our setups (user 2026-11-05, L8 motion lab). Every input is known at the close of the day (causal).

State of a day = SPY trend (close > EMA200: ↑ / ↓) × SPY realised vol (20-day, above / below its own 1-year median) × breadth
(share of eligible stocks with close > their EMA50; terciles frozen on 2004-12) → 2 × 2 × 3 = 12 states.
  transitions   daily Markov matrix (2004-22), stay probability and expected duration per state
  market        mean raw 20-day forward return of all eligible stocks by state (the market's own drift, Book60-independent)
  setups        for every Brain edge with a historical Edge book: mean cell-excess A (Book60) of its fires by state, 2004-22,
                with the days count — which state each setup needs
  timeline      monthly share of each state 2004 → today (2023-26 shown, descriptive)
Output lake/motion/regime.json."""
import os, sys, json, time
import numpy as np, pandas as pd
from . import paths

OUT = os.path.join(paths.LAKE, "motion")


def build(log=print):
    from .engine import Store
    t0 = time.time(); st = Store.get(); N = st.N; days = st.days; D = len(days)
    day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid); elig = np.asarray(st.elig)
    c = pd.read_parquet(paths.BARS, columns=["close"]).close.to_numpy(float)
    e50 = pd.Series(c).groupby(tid).transform(lambda s: s.ewm(span=50, adjust=False, min_periods=50).mean()).to_numpy()
    ok = np.isfinite(e50) & (c >= 5)                     # breadth over every $5+ stock (eligibility needs a matured outcome → empty at the edge)
    above = np.bincount(day[ok], (c[ok] > e50[ok]).astype(float), D) / np.maximum(np.bincount(day[ok], minlength=D), 1)
    spy = pd.Series(np.asarray(st.dense_arr("C:spy"))).groupby(day).first().reindex(range(D)).fillna(-1).astype(int).to_numpy()
    trend = np.where(spy < 0, -1, np.where(spy <= 1, 1, 0)); vol = np.where(spy < 0, -1, np.where(spy % 2 == 1, 1, 0))
    cut = np.searchsorted(days, "2013-01-01"); t1, t2 = np.nanquantile(above[:cut], [1 / 3, 2 / 3])
    br = np.where(above <= t1, 0, np.where(above <= t2, 1, 2))
    state = np.where((trend >= 0) & (vol >= 0), trend * 6 + vol * 3 + br, -1)
    TL = ["↓", "↑"]; VL = ["მშვიდი", "ვოლატ."]; BL = ["ვიწრო", "საშუალო", "ფართო"]
    name = {s: f"SPY{TL[s // 6]} · {VL[(s // 3) % 2]} · სიგანე {BL[s % 3]}" for s in range(12)}
    hold = int(np.searchsorted(days, "2023-01-01"))
    st_h = state[:hold]; T = np.zeros((12, 12))
    for a, b in zip(st_h[:-1], st_h[1:]):
        if a >= 0 and b >= 0:
            T[a, b] += 1
    P = T / np.maximum(T.sum(1, keepdims=True), 1)
    dur = {name[s]: round(float(1 / max(1 - P[s, s], 1e-6)), 1) for s in range(12) if T[s].sum() > 0}
    # market drift by state (raw 20-day forward return of all eligible stocks)
    f20 = np.full(N, np.nan); same = np.zeros(N, bool); same[:-20] = tid[20:] == tid[:-20]; f20[:-20] = c[20:] / c[:-20] - 1; f20[~same] = np.nan
    mk = elig & np.isfinite(f20); dm = np.bincount(day[mk], f20[mk], D) / np.maximum(np.bincount(day[mk], minlength=D), 1)
    market = {name[s]: {"days_2004_22": int((st_h == s).sum()), "fwd20_mean_pct": round(float(np.nanmean(dm[:hold - 20][st_h[:hold - 20] == s]) * 100), 2) if (st_h[:hold - 20] == s).any() else None,
                        "days_2023_26": int((state[hold:] == s).sum())} for s in range(12)}
    # setups by state (Brain edges with a hist Edge book)
    from .n44_why import default_signals
    A = np.asarray(st.Akind["book60"], np.float64); M = np.asarray(st.Mkind["book60"]); okA = elig & np.isfinite(A) & (M >= 0) & (M <= D - 1)
    setups = {}
    for S in default_signals():
        r = st.atom_rows(S); r = r[okA[r] & (day[r] < hold)]
        if len(r) < 1000:
            continue
        sd = state[day[r]]; row = {}
        for s in range(12):
            m = sd == s; dd = np.unique(day[r[m]])
            if len(dd) >= 50:
                x = pd.Series(A[r[m]]).groupby(day[r[m]]).mean()
                row[name[s]] = {"A": round(float(x.mean()), 2), "days": int(len(dd))}
        setups[S] = row
    mon = pd.Series(state).groupby(pd.Series(days).str[:7].to_numpy()).apply(lambda x: np.bincount(x[x >= 0], minlength=12) / max((x >= 0).sum(), 1))
    timeline = [{"m": m, **{str(s): round(float(v[s]), 3) for s in range(12)}} for m, v in mon.items()]
    cur = int(state[-1])
    res = {"built": time.strftime("%FT%T"), "names": [name[s] for s in range(12)], "breadth_cuts": [round(float(t1), 3), round(float(t2), 3)],
           "current": {"state": name.get(cur), "breadth": round(float(above[-1]), 3), "day": str(days[-1])},
           "transition": np.round(P, 3).tolist(), "expected_days": dur, "market": market, "setups": setups, "timeline": timeline}
    os.makedirs(OUT, exist_ok=True); json.dump(res, open(os.path.join(OUT, "regime.json"), "w"), ensure_ascii=False)
    log("L8.4 done · today:", res["current"], f"[{time.time()-t0:.0f}s]")


def read():
    p = os.path.join(OUT, "regime.json")
    return json.load(open(p)) if os.path.exists(p) else None


if __name__ == "__main__":
    from analytics.weekly import due
    a = sys.argv[1:]
    if a and a[0] == "--weekly" and not due():
        print("L8.4: weekly — skipped"); sys.exit(0)
    build(); sys.exit(0)
