"""E1_BOOK_V1 — sealed account run (engine setup + sim copied from research_out/system_v1/run.py; new fractional book). SYSTEM_V1 docstring follows:
SYSTEM_V1 — sealed account-level run (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/system_v1/run.py <seal16>
Engine (sim, account, seg, one, regime inputs) copied from research_out/regime_expo_v1/run.py; the only change is the same-day order key (prio)."""
import os, sys, json, hashlib, time, glob, gzip
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from numba import njit
from analytics import paths
from analytics.engine import Store
from analytics.n44_why import default_signals
from book2 import Book21

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); SYSD = os.path.join(ROOT, "research_out", "system_v1"); S = 0.0015; MAX_SEC = 0.40
SEEDS = [SPEC["seed"] + k for k in range(10)]; OFFS = [0, 5, 10, 15, 20]


# exit engine copied verbatim from research_out/stop_map_v1/test.py (STOP_MAP_V1, seal 95401c9abf3b09af); BOOK parameters only
@njit(cache=False)
def sim(o, h, l, c, atrp, idx, ends_of, S, mode, val, trail, be, ch):
    """same ordering as book2.trail_v2: per bar hard stop (open, low) → trail (open, low) → break-even (open, low) → chandelier (close);
    the running high / break-even arm / highest close are updated after the tests. reason 0 time, 1 hard, 2 trail, 3 BE, 4 chandelier."""
    n = len(idx); out = np.full(n, np.nan); xb = np.full(n, -1); why = np.full(n, -1)
    for k in range(n):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend:
            continue
        e = o[b + 1] * (1 + S); a = atrp[b]
        if not (e > 0) or not (a == a):
            continue
        X = val if mode == 1 else (min(max(val * a, 0.03), 0.60) if mode == 2 else 1.0)
        hd = e * (1 - X) if mode > 0 else -1.0
        tr = min(max(a * 12.0, max(X, 0.15)), 0.60)
        pk = e; mc = e; arm = False; chd = 3.0 * a * e
        end = min(b + 61, jend); r = np.nan; q = b + 1; rs = 0
        for q in range(b + 1, end):
            if mode > 0:
                if q > b + 1 and o[q] <= hd:
                    r = o[q] / e - 1 - S; rs = 1; break
                if l[q] <= hd:
                    r = hd / e - 1 - S; rs = 1; break
            if trail == 1:
                ts = pk * (1 - tr)
                if q > b + 1 and o[q] <= ts:
                    r = o[q] / e - 1 - S; rs = 2; break
                if l[q] <= ts:
                    r = ts / e - 1 - S; rs = 2; break
            if be == 1 and arm:
                if o[q] <= e:
                    r = o[q] / e - 1 - S; rs = 3; break
                if l[q] <= e:
                    r = -S; rs = 3; break
            if ch == 1:
                if c[q] > mc:
                    mc = c[q]
                if c[q] < mc - chd:
                    r = c[q] / e - 1 - S; rs = 4; break
            if h[q] > pk:
                pk = h[q]
            if be == 1 and h[q] >= e * (1 + a):
                arm = True
        if r != r:
            r = c[end - 1] / e - 1 - S; q = end - 1; rs = 0
        out[k] = r * 100; xb[k] = q - b; why[k] = rs
    return out, xb, why


st = Store.get(); days = np.asarray(st.days); N = st.N; day = np.asarray(st.day).astype(np.int64); D = len(days); tid_all = np.asarray(st.tid)
bk = Book21(first="2004-01-02", last=str(days[-1]), hist=paths.BARS); assert bk.n == N
Dd = bk.D; he = bk.horizon_end; c = bk.c; o_ = bk.o
smap = json.load(open(os.path.join(ROOT, "data", "sector_map.json")))
sym = bk.B.sym.astype(str).str.split("~").str[0].to_numpy()

# ── regime inputs (known at the close) ──
px = {}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    for r in json.load(gzip.open(p)):
        if r["T"] == "SPY":
            px[os.path.basename(p)[:10]] = r["c"]; break
spy = pd.Series(px).sort_index(); log("SPY closes", len(spy), spy.index[0], spy.index[-1])
ema = spy.ewm(span=200, adjust=False).mean(); rv = np.log(spy).diff().rolling(20).std() * np.sqrt(252)
spy_d = spy.reindex(days).ffill().to_numpy(); ema_d = ema.reindex(days).ffill().to_numpy(); rv_d = rv.reindex(days).ffill().to_numpy()
e50 = pd.Series(c).groupby(tid_all).transform(lambda s: s.ewm(span=50, adjust=False, min_periods=50).mean()).to_numpy()
okb = np.isfinite(e50) & (c >= 5)
breadth = np.bincount(day[okb], (c[okb] > e50[okb]).astype(float), D) / np.maximum(np.bincount(day[okb], minlength=D), 1); del e50
cut = np.searchsorted(days, "2013-01-01"); b_lo = float(np.nanquantile(breadth[np.searchsorted(days, "2004-01-02"):cut], 1 / 3))
sig = {"R1_TREND": np.where(spy_d < ema_d, 5, 10),
       "R2_VOLTARGET": np.where(np.isfinite(rv_d), np.round(10 * np.clip(0.16 / np.maximum(rv_d, 1e-9), 0.3, 1.0)), 10).astype(int),
       "R3_BREADTH": np.where(breadth <= b_lo, 5, 10)}
LIMIT = {k: np.r_[10, v[:-1]].astype(int) for k, v in sig.items()}          # day t uses the close of t−1
LIMIT["BASE"] = np.full(D, 10)
log("breadth lower tercile", round(b_lo, 3), {k: round(float((v < 10).mean()), 3) for k, v in LIMIT.items()})


def seg(curve, cal_lo, lo, hi):
    i0 = max(np.searchsorted(days, lo) - cal_lo, 0); i1 = np.searchsorted(days, hi, side="right") - cal_lo
    C = curve[i0:i1]; C = C[np.isfinite(C)]
    if len(C) < 30:
        return None
    r = C[1:] / C[:-1] - 1; yrs = len(C) / 252
    return {"sharpe": float(r.mean() / r.std() * np.sqrt(252)) if r.std() > 0 else np.nan, "maxdd": float((C / np.maximum.accumulate(C) - 1).min() * 100),
            "cagr": float(((C[-1] / C[0]) ** (1 / yrs) - 1) * 100), "ret": float((C[-1] / C[0] - 1) * 100)}




spy_d = spy.reindex(days).ffill().to_numpy()


def book(rows, R, xbar, size, maxpos, overlay, cal_lo, cal_hi, seed, offset):
    ent = day[rows + 1]; xd = day[xbar]; tkr = tid_all[rows]
    rng = np.random.default_rng(seed); o = np.lexsort((rng.random(len(rows)), ent)); starts = np.searchsorted(ent[o], np.arange(cal_lo, cal_hi + 2))
    C = 1.0; open_ = {}; by_exit = {}; held = set(); curve = np.full(cal_hi - cal_lo + 1, np.nan); eq_prev = 1.0; used = []
    t0_ = cal_lo + offset
    for t in range(t0_, cal_hi + 1):
        for k in o[starts[t - cal_lo]:starts[t - cal_lo + 1]]:                      # entries at the open of t, funded at the previous close
            if len(open_) >= maxpos:
                break
            if tkr[k] in held:
                continue
            val = size * eq_prev; e0 = o_[rows[k] + 1]
            open_[k] = [val / (e0 * (1 + S)), val, rows[k] + 1]; held.add(tkr[k]); C -= val
            by_exit.setdefault(max(int(xd[k]), t), []).append(k)
        if overlay and t > t0_:
            C *= spy_d[t] / spy_d[t - 1]
        for k in by_exit.pop(t, ()):                                                # exit proceeds back to the sleeve at the close of the exit day
            p = open_.pop(k); C += p[1] * (1 + R[k] / 100.0); held.discard(tkr[k])
        mv = 0.0
        for k, p in open_.items():
            j = p[2]
            while j < xbar[k] and day[j + 1] <= t:
                j += 1
            p[2] = j; mv += p[0] * c[j]
        eq_prev = C + mv; curve[t - cal_lo] = eq_prev; used.append(len(open_))
    return curve, float(np.mean(used))


WINS = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", str(days[-1]))}
LO, HI = "2004-01-02", str(days[-1])
def prep(r):
    r = np.unique(np.asarray(r, np.int64)); r = r[bk.ok[r] & np.isfinite(bk.atrp[r]) & (Dd[r] >= LO) & (r + 1 < bk.ends_of[r])]
    R, XB, _ = sim(bk.o, bk.h, bk.l, bk.c, bk.atrp, r, bk.ends_of, S, 1, 0.15, 1, 0, 0)
    k = np.isfinite(R); return r[k], R[k], (r + XB)[k]
Cd = pd.read_parquet(f"{SYSD}/data/cands.parquet"); e1 = Cd[Cd.kind == "E1"].row.to_numpy()
assert (Dd[e1] == Cd[Cd.kind == "E1"].d.to_numpy()).all()
Sh = pd.read_parquet(f"{H}/data/shocks.parquet")
keymap = pd.Series(np.arange(N), index=pd.MultiIndex.from_arrays([bk.B.sym.astype(str).to_numpy(), Dd])); keymap = keymap[~keymap.index.duplicated()]
shr = keymap.reindex(pd.MultiIndex.from_arrays([Sh.sym.astype(str).to_numpy(), Sh.d.astype(str).to_numpy()])).dropna().astype(np.int64).to_numpy()
rE, RE, xE = prep(e1); rS, RS, xS = prep(shr)
log("E1 rows", len(rE), "shock rows", len(rS), "(shock file", len(Sh), ")")
cal_lo, cal_hi = int(np.searchsorted(days, LO)), int(np.searchsorted(days, HI, side="right") - 1)
recs = []
def run(arm, rows, R, xb, size, maxpos, overlay, so, extra=None):
    for sd, off in so:
        cv, mu = book(rows, R, xb, size, maxpos, overlay, cal_lo, cal_hi, sd, off)
        rec = {"arm": arm, "seed": sd, "off": off, "open_med": round(mu, 2), **(extra or {})}
        for w, (a, b) in WINS.items():
            m = seg(cv, cal_lo, a, b)
            if m: rec.update({f"{w}_{k}": round(x, 4) for k, x in m.items()})
        rec["yearly"] = {y: round(m["ret"], 2) for y in range(2004, int(HI[:4]) + 1) if (m := seg(cv, cal_lo, f"{y}-01-01", f"{y}-12-31"))}
        recs.append(rec)
SO = [(sd, off) for sd in SEEDS for off in OFFS]
for ov, nm in ((True, "OVERLAY"), (False, "SLEEVE")):
    run(f"E1_{nm}", rE, RE, xE, 0.025, 40, ov, SO); log(f"E1_{nm} done")
    run(f"SHOCK_{nm}", rS, RS, xS, 0.025, 40, ov, SO); log(f"SHOCK_{nm} done")
run("E1_OVERLAY_1.5", rE, RE, xE, 0.015, 66, True, SO); run("E1_OVERLAY_5", rE, RE, xE, 0.05, 20, True, SO); log("sizes done")
per_day = pd.Series(day[rE]).value_counts()
pool = np.flatnonzero(bk.ok & np.isfinite(bk.atrp) & (Dd >= LO) & (np.arange(N) + 1 < bk.ends_of))
pday = day[pool]; ordr = np.argsort(pday, kind="stable"); pool, pday = pool[ordr], pday[ordr]; st_ = np.searchsorted(pday, np.arange(D + 1))
prng = np.random.default_rng(SPEC["seed"] + 777)
for dr in range(5):
    pick = []
    for d_, k_ in per_day.items():
        a, b = st_[d_], st_[d_ + 1]
        if b > a: pick.append(pool[a + prng.choice(b - a, size=min(k_, b - a), replace=False)])
    rP, RP, xP = prep(np.concatenate(pick))
    for ov, nm in ((True, "OVERLAY"), (False, "SLEEVE")):
        run(f"PLACEBO_{nm}", rP, RP, xP, 0.025, 40, ov, [(sd, 0) for sd in SEEDS], {"draw": dr})
    log("placebo draw", dr)
DF = pd.DataFrame(recs); DF.drop(columns=["yearly"]).to_csv(f"{H}/runs.csv", index=False)
spy_m = {w: {k: round(v, 4) for k, v in seg(spy_d, 0, a, b).items()} for w, (a, b) in WINS.items()}
for y in ("2008", "2022"): spy_m[f"Y{y}"] = round(seg(spy_d, 0, f"{y}-01-01", f"{y}-12-31")["ret"], 2)
BSEAL = SEAL
res = {"name": SPEC["name"], "seal": BSEAL, "run": time.strftime("%FT%T"), "rows": {"E1": int(len(rE)), "SHOCK": int(len(rS))}, "SPY": spy_m, "arms": {}}
for arm in DF.arm.unique():
    x = DF[DF.arm == arm]; res["arms"][arm] = {}
    for w in WINS:
        res["arms"][arm][w] = {"sharpe_med": round(float(x[f"{w}_sharpe"].median()), 3), "sharpe_gt_spy": int((x[f"{w}_sharpe"] > spy_m[w]["sharpe"]).sum()), "paths": int(len(x)),
                               "cagr_med": round(float(x[f"{w}_cagr"].median()), 2), "maxdd_med": round(float(x[f"{w}_maxdd"].median()), 2),
                               "sharpe_p10_p90": [round(float(x[f"{w}_sharpe"].quantile(q)), 3) for q in (0.1, 0.9)]}
    res["arms"][arm]["open_med"] = round(float(x.open_med.median()), 1)
    res["arms"][arm]["yearly_med"] = pd.DataFrame(list(x.yearly)).median().round(2).to_dict()
A = res["arms"]["E1_OVERLAY"]; Bs = res["arms"]["E1_SLEEVE"]
if A["MINE"]["sharpe_gt_spy"] < 25:
    ver = {"H1": "STOP (first test)", "H2": "STOP (first test)"}
else:
    h1 = all(A[w]["sharpe_gt_spy"] >= 40 and A[w]["cagr_med"] > spy_m[w]["cagr"] for w in ("MINE", "VERIFY"))
    h2 = all(Bs[w]["sharpe_med"] >= spy_m[w]["sharpe"] for w in ("MINE", "VERIFY"))
    ver = {"H1": "SUPPORTED" if h1 else "NULL", "H2": "SUPPORTED" if h2 else "NULL"}
res["verdict"] = ver
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("SPY", spy_m)
for arm, v in res["arms"].items(): log(arm, {w: v[w] for w in WINS}, "open", v["open_med"])
log("VERDICT", ver)
