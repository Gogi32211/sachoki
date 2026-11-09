"""S_DRAMATURGY_V1 — the order of ⭐ S situations around rises (user 2026-11-09: "S-ebisgan shevqmnat dramaturgia — barebis
mimdevrobaze romeli S-ebidan romel S-ebze unda gadavides roca xdeba aRmasvla").

Plan approved in chat ("ki, daiwye"). DESCRIPTIVE study, not sealed:
  A  map  — rise starts (pivot low ±10 bars with ≥ 3 ATR up within 20 bars; OUTCOME-DEFINED, description only) and fall starts
            (mirror) vs a matched control (one random eligible bar per event, same day × price band × ATR quintile). Rate of every S
            at offsets −20..+20, lift = rise / control. Phases: prep −20..−6 · pre-turn −5..−1 · turn 0..+2 · rise +3..+10 · late +11..+20.
            Transitions: A onset in prep (−20..−6) → B onset in turn window (−5..+2); lift vs control.
  B  check — top 10 transitions by lift, SELECTED on 2004-14 rise starts only; live event = B onset at t with an A onset in
            t−20..t−1 (same chain). Book60 market-excess (PROTOCOL_V3 A) day-mean on CHECK 2015-21 vs B-onset-without-A and vs
            A-onset (both controls). "Informative" = Δ ≥ +0.19 vs both and pair − B-alone positive in ≥ 5/7 check years.
            2022-26 shown descriptively. A pass is a seal candidate, not an edge.
usage: nice -n 15 backend/.venv/bin/python research_out/s_dramaturgy_v1/run.py > research_out/s_dramaturgy_v1/run.out 2>&1
"""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd, pyarrow.parquet as pq  # noqa: E401
from numpy.lib.stride_tricks import sliding_window_view as swv  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
from analytics.engine import Store  # noqa: E402
from analytics.saved import favourites, code  # noqa: E402
from analytics.words import mask, BYID  # noqa: E402
from analytics.fav_row import _label  # noqa: E402
from analytics import paths  # noqa: E402

st = Store.get(); N = st.N
tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); days = st.days; yr = np.asarray(st.year)[day]
el = np.asarray(st.elig).astype(bool)
log("lake rows", N, "eligible", int(el.sum()), "days", days[0], days[-1])

# ---- situations → bit matrix --------------------------------------------------------------------------------------
SIT = [f for f in favourites() if f["kind"] == "situation" and f.get("words")]
SIT = sorted(SIT, key=lambda f: int(code(f)[1:]) if code(f)[1:].isdigit() else 999)
K = len(SIT); assert K <= 63
names = [code(f) for f in SIT]; labels = {code(f): _label(f) for f in SIT}
log("situations", K, names)
idx = np.arange(N, dtype=np.int64)
wcache = {}


def wmask(wid, lag):
    k = (wid, lag)
    if k not in wcache:
        m = mask(wid, idx)
        if lag:
            s = np.zeros(N, bool); s[lag:] = m[:-lag] & (tid[lag:] == tid[:-lag]); m = s
        wcache[k] = m
    return wcache[k]


S = np.zeros(N, np.int64)
for j, f in enumerate(SIT):
    W = np.ones(N, bool)
    for w in f["words"]:
        if w["id"] in BYID:
            W &= wmask(w["id"], int(w.get("lag") or 0))
    S |= (W.astype(np.int64) << j)
del wcache
same_prev = np.r_[False, tid[1:] == tid[:-1]]
prevS = np.r_[0, S[:-1]]; prevS[~same_prev] = 0
O = S & ~prevS                                                     # onset bits (first bar of an episode)
share = np.array([((S >> j) & 1)[el].mean() for j in range(K)])
log("bits built; share of eligible bars per S:", {names[j]: round(float(share[j]) * 100, 2) for j in range(K)})

# ---- bars → rise / fall starts (outcome-defined labels, description only) ---------------------------------------------
B = pq.read_table(paths.BARS, columns=["high", "low", "close", "atr_14"]).to_pandas()
h, l, c, atr = (B[x].to_numpy(np.float64) for x in ("high", "low", "close", "atr_14")); del B
P, F = 10, 20
ok = np.zeros(N, bool); ok[P:N - F] = (tid[:N - F - P] == tid[P:N - F]) & (tid[P + F:] == tid[P:N - F])
lw = swv(l, 2 * P + 1).min(1); hw = swv(h, 2 * P + 1).max(1)
piv_lo = np.zeros(N, bool); piv_hi = np.zeros(N, bool)
piv_lo[P:N - P] = l[P:N - P] <= lw; piv_hi[P:N - P] = h[P:N - P] >= hw
fmax = np.full(N, np.nan); fmin = np.full(N, np.nan)
fmax[:N - F] = swv(h[1:], F).max(1)[:N - F]; fmin[:N - F] = swv(l[1:], F).min(1)[:N - F]
good = ok & el & np.isfinite(atr) & (atr > 0) & (c > 0)
rise = good & piv_lo & (fmax >= l + 3 * atr)
fall = good & piv_hi & (fmin <= h - 3 * atr)
log("rise starts", int(rise.sum()), "fall starts", int(fall.sum()))

# matched control: same day × band × ATR quintile, from eligible good bars
band = np.digitize(c, [21, 89]); atrp = np.where(c > 0, atr / c, np.nan)
pool = np.flatnonzero(good & np.isfinite(atrp))
q = pd.Series(atrp[pool]).groupby(day[pool]).rank(pct=True).to_numpy(); aq = np.minimum((q * 5).astype(int), 4)
cell_pool = (day[pool] * 3 + band[pool]) * 5 + aq
o = np.argsort(cell_pool, kind="stable"); pool, cell_pool = pool[o], cell_pool[o]
uc, us, un = np.unique(cell_pool, return_index=True, return_counts=True)
CELL = np.full(N, -1, np.int64); CELL[pool] = cell_pool
rng = np.random.default_rng(20261124)


def control(ev):
    ev = ev[CELL[ev] >= 0]; j = np.searchsorted(uc, CELL[ev])
    return pool[us[j] + (rng.random(len(ev)) * un[j]).astype(np.int64)]


OFF = np.arange(-20, 21)
PH = {"prep −20..−6": (-20, -6), "pre-turn −5..−1": (-5, -1), "turn 0..+2": (0, 2), "rise +3..+10": (3, 10), "late +11..+20": (11, 20)}


def profile(ev):
    """rate (%) of each S at each offset, same chain only"""
    R = np.zeros((len(OFF), K))
    for i, k in enumerate(OFF):
        r = ev + k; okk = (r >= 0) & (r < N); okk[okk] &= tid[r[okk]] == tid[ev[okk]]
        x = S[r[okk]]
        R[i] = [((x >> j) & 1).mean() * 100 for j in range(K)]
    return R


def window_or(ev, lo, hi, arr):
    out = np.zeros(len(ev), np.int64)
    for k in range(lo, hi + 1):
        r = ev + k; okk = (r >= 0) & (r < N); okk[okk] &= tid[r[okk]] == tid[ev[okk]]
        out[okk] |= arr[r[okk]]
    return out


def bits(x):
    return ((x[:, None] >> np.arange(K)) & 1).astype(np.float32)


def pairs(ev):
    a = bits(window_or(ev, -20, -6, O)); b = bits(window_or(ev, -5, 2, O))
    return (a.T @ b) / len(ev) * 100, a.mean(0) * 100, b.mean(0) * 100       # % of events with A-onset in prep and B-onset in turn


res = {"label": "descriptive — rise / fall starts are outcome-defined; only Part B's CHECK window is evidence",
       "situations": {n: {"label": labels[n], "share_pct": round(float(share[j]) * 100, 2)} for j, n in enumerate(names)}}
evr = np.flatnonzero(rise); evf = np.flatnonzero(fall)
if len(evr) > 600_000:
    evr = np.sort(rng.choice(evr, 600_000, replace=False))
if len(evf) > 600_000:
    evf = np.sort(rng.choice(evf, 600_000, replace=False))
cr = control(evr); cf = control(evf)
Pr, Pf, Pc, Pcf = profile(evr), profile(evf), profile(cr), profile(cf)
log("profiles done", len(evr), len(evf))
with np.errstate(divide="ignore", invalid="ignore"):
    Lr = Pr / Pc; Lf = Pf / Pcf
mapA = {}
for j, n in enumerate(names):
    ph = {}
    for p, (lo, hi) in PH.items():
        m = (OFF >= lo) & (OFF <= hi)
        ph[p] = {"rise_lift": round(float(Pr[m, j].mean() / max(Pc[m, j].mean(), 1e-9)), 2),
                 "fall_lift": round(float(Pf[m, j].mean() / max(Pcf[m, j].mean(), 1e-9)), 2),
                 "rise_rate": round(float(Pr[m, j].mean()), 2), "ctrl_rate": round(float(Pc[m, j].mean()), 2)}
    pk = int(np.nanargmax(np.where(np.isfinite(Lr[:, j]), Lr[:, j], -1)))
    mapA[n] = {"phases": ph, "peak_offset_rise": int(OFF[pk]), "peak_lift_rise": round(float(Lr[pk, j]), 2),
               "by_offset_rise": [round(float(x), 2) for x in Lr[:, j]], "by_offset_fall": [round(float(x), 2) for x in Lf[:, j]],
               "rate_rise_by_offset": [round(float(x), 2) for x in Pr[:, j]]}
res["A_map"] = mapA

Mr, ar, br = pairs(evr); Mc, ac, bc = pairs(cr); Mf, af, bf = pairs(evf)
pl = []
for a in range(K):
    for b in range(K):
        if Mr[a, b] * len(evr) / 100 >= 300 and Mc[a, b] > 0:
            pl.append({"A": names[a], "B": names[b], "rise_pct": round(float(Mr[a, b]), 3), "ctrl_pct": round(float(Mc[a, b]), 3),
                       "fall_pct": round(float(Mf[a, b]), 3), "lift": round(float(Mr[a, b] / Mc[a, b]), 2),
                       "lift_vs_fall": round(float(Mr[a, b] / max(Mf[a, b], 1e-9)), 2),
                       "single_lift": round(float(Mr[a, b] / Mc[a, b]) / max((ar[a] / max(ac[a], 1e-9)) * (br[b] / max(bc[b], 1e-9)), 1e-9), 2)})
res["A_transitions_top"] = sorted(pl, key=lambda x: -x["lift"])[:40]
log("transitions", len(pl))

# ---- Part B: selection on 2004-14 rise starts, check 2015-21 ---------------------------------------------------------
sel = evr[(yr[evr] >= 2004) & (yr[evr] <= 2014)]; csel = control(sel)
Ms, _, _ = pairs(sel); Mcs, _, _ = pairs(csel)
cand = []
for a in range(K):
    for b in range(K):
        if a != b and Ms[a, b] * len(sel) / 100 >= 200 and Mcs[a, b] > 0:
            cand.append((Ms[a, b] / Mcs[a, b], a, b))
top = sorted(cand, reverse=True)[:10]
R60 = pq.read_table(paths.OUTCOMES, columns=["R_book60"]).column(0).to_numpy(zero_copy_only=False).astype(np.float64)
okr = el & np.isfinite(R60); nd = len(days)
mu = np.bincount(day[okr], R60[okr], minlength=nd) / np.maximum(np.bincount(day[okr], minlength=nd), 1)
A60 = R60 - mu[day]; del R60                                       # protocol v3: R − same-day mean of eligible bars
aok = el & np.isfinite(A60)


def dstat(m, lo, hi):
    r = np.flatnonzero(m & aok & (yr >= lo) & (yr <= hi))
    if len(r) < 30:
        return {"n": int(len(r))}
    dm = pd.Series(A60[r]).groupby(day[r]).mean()
    return {"n": int(len(r)), "days": int(len(dm)), "tickers": int(len(np.unique(tid[r]))), "M_daymean": round(float(dm.mean()), 3),
            "M_mean": round(float(A60[r].mean()), 3), "M_median": round(float(np.median(A60[r])), 3)}


def yearly(m, lo, hi):
    r = np.flatnonzero(m & aok & (yr >= lo) & (yr <= hi))
    return pd.Series(A60[r]).groupby(yr[r]).mean()


onset_bit = lambda j: ((O >> j) & 1).astype(bool)


_st = np.r_[0, np.flatnonzero(tid[1:] != tid[:-1]) + 1]
LO20 = np.maximum(np.arange(N) - 20, np.repeat(_st, np.diff(np.r_[_st, N])))


def prior_onset(j):
    cs = np.r_[0, np.cumsum(onset_bit(j).astype(np.int32))]
    return (cs[:-1] - cs[LO20]) > 0                                    # an onset in [i−20, i−1], same chain                                        # an onset in [i−W, i−1]


B_out = []
for lift_sel, a, b in top:
    pa = prior_onset(a); ob = onset_bit(b); oa = onset_bit(a)
    pair = ob & pa; b_alone = ob & ~pa; a_alone = oa
    row = {"A": names[a], "B": names[b], "lift_select_rise": round(float(lift_sel), 2)}
    for w, (lo, hi) in {"select_2004_14": (2004, 2014), "check_2015_21": (2015, 2021), "recent_2022_26": (2022, 2026)}.items():
        row[w] = {"pair": dstat(pair, lo, hi), "B_alone": dstat(b_alone, lo, hi), "A_onset": dstat(a_alone, lo, hi)}
    ck = row["check_2015_21"]
    g = lambda d: d.get("M_daymean")
    if None not in (g(ck["pair"]), g(ck["B_alone"]), g(ck["A_onset"])):
        d1 = g(ck["pair"]) - g(ck["B_alone"]); d2 = g(ck["pair"]) - g(ck["A_onset"])
        yp, yb = yearly(pair, 2015, 2021), yearly(b_alone, 2015, 2021)
        yy = (yp - yb).dropna()
        row["check"] = {"delta_vs_B_alone": round(d1, 3), "delta_vs_A_onset": round(d2, 3), "years_pos": f"{int((yy > 0).sum())}/{len(yy)}",
                        "informative": bool(d1 >= 0.19 and d2 >= 0.19 and (yy > 0).sum() >= 5)}
    B_out.append(row)
    log("B", names[a], "→", names[b], json.dumps(row.get("check"), ensure_ascii=False))
res["B_check"] = B_out
res["counts"] = {"rise_starts_used": int(len(evr)), "fall_starts_used": int(len(evf)), "rise_starts_2004_14": int(len(sel))}
json.dump(res, open(os.path.join(H, "RESULT.json"), "w"), indent=1, ensure_ascii=False)
log("done")
