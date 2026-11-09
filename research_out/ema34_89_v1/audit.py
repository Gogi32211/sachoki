"""EMA34_89_V1 candidate-audit (A5) — H2 band dip and H3 EMA89 reclaim, run on the Analytics lake labels (post-seal audit).
Flags recomputed on the lake's own bars (analytics_lake/bars_1d.parquet, row = lake row): EMA34/EMA89 per chain, ewm adjust=False.
Measured like analytics.cli audit: DAY-MEAN over the 7 purged validate folds 2009-2022 (lake HOLD 2023-01-01), labels
A_book60 (matched excess, yA), AI_book60 (factor-free idio, yI), yA winsorised 1/99 (yAw), C:band.
KILL (any one, stated before running): day-mean yA <= 0 · without top-20 tickers <= 0 · yA − 0.50 (cost 50 bp) <= 0 ·
idio <= 0 · trim 1/99 <= 0 · fewer than 2 of 3 bands > 0.
Extra (stated before running, KILL if fails): EMA span plateau — all 4 neighbours (30/80, 30/100, 40/80, 40/100) day-mean yA > 0 ·
mass-day cap (≤ 10 random events per day) day-mean yA > 0 · 20-bar cooldown per ticker day-mean yA > 0.
Reported only: 2023-26 (lake holdout, matured rows) day-mean yA; event-mean vs day-mean."""
import os, json
import numpy as np, pandas as pd
L = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"; A = f"{L}/atoms"; OUT = f"{A}/out"
B = pd.read_parquet(f"{L}/bars_1d.parquet", columns=["ticker", "d", "low", "close"])
n = len(B); tk = B.ticker.to_numpy(); c = B.close.to_numpy(float); lo = B.low.to_numpy(float)
tid = np.load(f"{A}/tid.npy"); assert len(tid) == n
day = np.load(f"{A}/day.npy").astype(np.int64); days = np.array(json.load(open(f"{A}/days.json"))); D = len(days)
elig = np.load(f"{OUT}/elig.npy"); yA = np.load(f"{OUT}/A_book60.npy").astype(float); yI = np.load(f"{OUT}/AI_book60.npy").astype(float)
Mk = np.load(f"{OUT}/M_book60.npy"); band = np.load(f"{A}/dense/C:band.npy")
st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; sid = np.repeat(np.arange(len(st)), np.diff(np.r_[st, n])); pos = np.arange(n) - st[sid]
hold = int(np.searchsorted(days, "2023-01-01"))
ok = elig & np.isfinite(yA) & np.isfinite(yI) & (day < hold)
okH = elig & np.isfinite(yA) & (Mk >= 0) & (Mk <= D - 1) & (day >= hold)
lo1, hi1 = np.percentile(yA[ok], [1, 99]); yAw = np.clip(yA, lo1, hi1)
dd = np.arange(D); VAL = np.zeros(D, bool)
for k in range(7):
    v0 = int(np.searchsorted(days, f"{2009 + 2 * k}-01-01")); v1 = int(np.searchsorted(days, f"{2011 + 2 * k}-01-01")) - 1
    VAL |= (dd >= v0) & (dd + 61 <= v1)
G = pd.Series(c).groupby(sid)
EMA = {s: G.transform(lambda x: x.ewm(span=s, adjust=False).mean()).to_numpy() for s in (30, 34, 40, 80, 89, 100)}


def lag(x):
    o = np.empty_like(x); o[1:] = x[:-1]; o[0] = x[0]; o[pos == 0] = False if x.dtype == bool else np.nan
    return o


def flags(f, s):
    ef, es = EMA[f], EMA[s]; up = ef > es; Z = up & (c > es) & (c < ef); R = up & (lo < es) & (c > es); w = pos >= 200
    return {"H2": Z & ~lag(Z) & w, "H3": R & ~lag(R) & w}


def dm(r, y):
    d = day[r]; cnt = np.bincount(d, minlength=D); s = np.bincount(d, y[r], D); v = cnt > 0
    return float((s[v] / cnt[v]).mean()) if v.any() else np.nan


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


rng = np.random.default_rng(20261124); res = {}
base = flags(34, 89)
for h in ("H2", "H3"):
    R = np.flatnonzero(base[h] & ok & VAL[day]); RH = np.flatnonzero(base[h] & okH)
    vc = pd.Series(tid[R]).value_counts(); keep = ~np.isin(tid[R], vc.index[:20])
    C = {"level_A_daymean": dm(R, yA), "event_mean_A": float(yA[R].mean()), "without_top20": dm(R[keep], yA), "cost_50bp": dm(R, yA) - 0.5,
         "idio": dm(R, yI), "trim_1_99": dm(R, yAw)}
    for b in range(3):
        C[f"band_{b}"] = dm(R[band[R] == b], yA)
    # mass-day cap: at most 10 random events per day
    o = np.lexsort((rng.random(len(R)), day[R])); Rs = R[o]; dsr = day[Rs]
    rank = np.arange(len(Rs)) - np.searchsorted(dsr, dsr); C["mass_day_cap10"] = dm(Rs[rank < 10], yA)
    # 20-bar cooldown per ticker (first event, then skip 20 bars)
    keepc = np.zeros(len(R), bool); last_t, last_p = -1, -10**9
    for i, r in enumerate(R):
        if tid[r] != last_t or pos[r] - last_p > 20:
            keepc[i] = True; last_t, last_p = tid[r], pos[r]
    C["cooldown20"] = dm(R[keepc], yA)
    for f, s in ((30, 80), (30, 100), (40, 80), (40, 100)):
        Rn = np.flatnonzero(flags(f, s)[h] & ok & VAL[day]); C[f"plateau_{f}_{s}"] = dm(Rn, yA)
    C["holdout_2023_26_daymean_A"] = dm(RH, yA)
    must = ["level_A_daymean", "without_top20", "cost_50bp", "idio", "trim_1_99", "mass_day_cap10", "cooldown20",
            "plateau_30_80", "plateau_30_100", "plateau_40_80", "plateau_40_100"]
    kill = [k for k in must if not (np.isfinite(C[k]) and C[k] > 0)]
    if sum(1 for b in range(3) if np.isfinite(C[f"band_{b}"]) and C[f"band_{b}"] > 0) < 2:
        kill.append("bands")
    res[h] = {"events_val": int(len(R)), "days_val": int(len(np.unique(day[R]))), "tickers_val": int(len(np.unique(tid[R]))),
              "top20_share": r3(vc.iloc[:20].sum() / vc.sum()), "events_holdout": int(len(RH)),
              "checks": {k: r3(v) for k, v in C.items()}, "verdict": "KILL" if kill else "PASS", "killed_by": kill}
    print(h, json.dumps(res[h], ensure_ascii=False), flush=True)
json.dump(res, open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "AUDIT.json"), "w"), indent=1, ensure_ascii=False)
