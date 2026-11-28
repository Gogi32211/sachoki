"""SYSTEM_V1 — sealed account-level run (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/system_v1/run.py <seal16>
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
SPEC = json.load(open(f"{H}/spec.json")); S = 0.0015; MAX_SEC = 0.40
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


def account(rows, R, xbar, sec_id, limit, cal_lo, cal_hi, seed, offset, prio=None):
    ent = day[rows + 1]; xd = day[xbar]; tkr = tid_all[rows]
    rng = np.random.default_rng(seed); tb = rng.random(len(rows)); o = np.lexsort((tb, ent)) if prio is None else np.lexsort((tb, prio, ent)); starts = np.searchsorted(ent[o], np.arange(cal_lo, cal_hi + 2))
    booked = 1.0; open_ = {}; by_exit = {}; held = set(); secv = {}; curve = np.full(cal_hi - cal_lo + 1, np.nan); used = []
    trims = 0
    def close_pos(k, ret):
        nonlocal booked
        p = open_.pop(k); booked += p[1] * ret / 100.0; secv[p[3]] -= p[2]; held.discard(p[4])
    for t in range(cal_lo + offset, cal_hi + 1):
        for k in by_exit.pop(t, ()):
            if k in open_:
                close_pos(k, R[k])
        L = int(limit[t])
        if len(open_) > L:
            ks = list(open_); rng.shuffle(ks)
            for k in ks[: len(open_) - L]:
                j = min(open_[k][5] + 1, xbar[k]); e0 = o_[rows[k] + 1]
                close_pos(k, (o_[j] / (e0 * (1 + S)) - 1 - S) * 100); trims += 1
        same_day = []
        for k in o[starts[t - cal_lo]:starts[t - cal_lo + 1]]:
            if len(open_) >= L:
                break
            if tkr[k] in held:
                continue
            val = booked / 10; s_ = sec_id[k]
            if secv.get(s_, 0.0) + val > MAX_SEC * booked + 1e-12:
                continue
            e0 = o_[rows[k] + 1]; sh = val / e0
            open_[k] = [sh, sh * e0 * (1 + S), val, s_, tkr[k], rows[k] + 1]; held.add(tkr[k]); secv[s_] = secv.get(s_, 0.0) + val
            if int(xd[k]) <= t:
                same_day.append(k)
            else:
                by_exit.setdefault(int(xd[k]), []).append(k)
        for k in same_day:
            close_pos(k, R[k])
        mv = 0.0; bs = 0.0
        for k, p in open_.items():
            j = p[5]
            while j < xbar[k] and day[j + 1] <= t:
                j += 1
            p[5] = j; mv += p[0] * c[j]; bs += p[1]
        curve[t - cal_lo] = booked - bs + mv; used.append(len(open_))
    return curve, float(np.mean(used)), trims


def seg(curve, cal_lo, lo, hi):
    i0 = max(np.searchsorted(days, lo) - cal_lo, 0); i1 = np.searchsorted(days, hi, side="right") - cal_lo
    C = curve[i0:i1]; C = C[np.isfinite(C)]
    if len(C) < 30:
        return None
    r = C[1:] / C[:-1] - 1; yrs = len(C) / 252
    return {"sharpe": float(r.mean() / r.std() * np.sqrt(252)) if r.std() > 0 else np.nan, "maxdd": float((C / np.maximum.accumulate(C) - 1).min() * 100),
            "cagr": float(((C[-1] / C[0]) ** (1 / yrs) - 1) * 100), "ret": float((C[-1] / C[0] - 1) * 100)}



def one(rows, R, xb, sec, limit, lo, hi, sd, off, wins, cri, arm, prio=None):
    cal_lo, cal_hi = int(np.searchsorted(days, lo)), int(np.searchsorted(days, hi, side="right") - 1)
    cv, mu, tr = account(rows, R, xb, sec, limit, cal_lo, cal_hi, sd, off, prio)
    rec = {"arm": arm, "seed": sd, "off": off, "slots_used": round(mu, 2), "trims": tr}
    for w, (a, b) in {**wins, **cri}.items():
        m = seg(cv, cal_lo, a, b)
        if m:
            rec.update({f"{w}_{k}": round(x, 4) for k, x in m.items()})
    rec["yearly"] = {y: round(m["ret"], 2) for y in range(int(lo[:4]), int(hi[:4]) + 1) if (m := seg(cv, cal_lo, f"{y}-01-01", f"{y}-12-31"))}
    return rec



WINS = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31")}
CRI = {"GFC": ("2007-10-01", "2009-06-30"), "Y2008": ("2008-01-01", "2008-12-31"), "Y2009": ("2009-01-01", "2009-12-31"), "COVID": ("2020-02-19", "2020-04-30"), "Y2020": ("2020-01-01", "2020-12-31")}
C = pd.read_parquet(f"{H}/data/cands.parquet"); assert int(C.row.max()) < N
assert (Dd[C.row.to_numpy()] == C.d.to_numpy()).all(), "cands.parquet rows do not match the lake frame"


def prep(r, lo, hi, he_max, kind_prio=None):
    r = np.asarray(r, np.int64); keep = bk.ok[r] & np.isfinite(bk.atrp[r]) & (Dd[r] >= lo) & (Dd[r] <= hi) & (he[r] <= he_max) & (r + 1 < bk.ends_of[r])
    r = r[keep]; pr = None if kind_prio is None else np.asarray(kind_prio)[keep]
    R, XB, _ = sim(bk.o, bk.h, bk.l, bk.c, bk.atrp, r, bk.ends_of, S, 1, 0.15, 1, 0, 0)
    k = np.isfinite(R); r, R, XB = r[k], R[k], XB[k]; pr = None if pr is None else pr[k]
    sec = np.array([smap.get(s, "?" + s) or "?" + s for s in sym[r]]); _, sec_id = np.unique(sec, return_inverse=True)
    return r, R, r + XB, sec_id, pr


def sys_rows(kinds, lo, hi, he_max):
    x = C[C.kind.isin(kinds)].copy(); x["p"] = np.where(x.kind == "E1", 0, 1)
    x = x.sort_values(["row", "p"]).drop_duplicates("row")              # a row that is both E1 and CF counts as E1
    return prep(x.row.to_numpy(), lo, hi, he_max, x.p.to_numpy())


LIMIT_VT, LIMIT_10 = LIMIT["R2_VOLTARGET"], LIMIT["BASE"]
HLO, HHI, HHE = "2004-01-02", "2021-09-30", "2021-12-31"
PLO, PHI = "2022-01-03", str(days[-1])
ARMS = {"SYS": (["E1", "CF_UP"], LIMIT_VT, True), "SYS_NOVT": (["E1", "CF_UP"], LIMIT_10, True), "SYS_NOE1": (["CF_UP"], LIMIT_VT, True),
        "SYS_NOCF": (["E1"], LIMIT_VT, True), "SYS_CFALL": (["E1", "CF_UP", "CF_DOWN"], LIMIT_VT, True)}
res = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T"), "candidates": {}}
recs, prod = [], []
for era, (lo, hi, hx) in {"hist": (HLO, HHI, HHE), "prod": (PLO, PHI, PHI)}.items():
    wins = WINS if era == "hist" else {"HOLDOUT": (PLO, PHI)}; cri = CRI if era == "hist" else {"Y2022": ("2022-01-01", "2022-12-31")}
    out = recs if era == "hist" else prod
    names = default_signals() if era == "hist" else [n for n in st.meta["names"] if n.startswith("EDGEP:")]
    rb = np.unique(np.concatenate([st.atom_rows(n) for n in names]))
    rB, RB, xB, sB, _ = prep(rb, lo, hi, hx); res["candidates"][f"{era}_BASE"] = int(len(rB))
    for sd in SEEDS:
        for off in OFFS:
            out.append(one(rB, RB, xB, sB, LIMIT_10, lo, hi if era == "prod" else HHE, sd, off, wins, cri, "BASE"))
    for arm, (kinds, lim, pri) in ARMS.items():
        r_, R_, x_, s_, p_ = sys_rows(kinds, lo, hi, hx); res["candidates"][f"{era}_{arm}"] = int(len(r_))
        for sd in SEEDS:
            for off in OFFS:
                out.append(one(r_, R_, x_, s_, lim, lo, hi if era == "prod" else HHE, sd, off, wins, cri, arm, p_))
        log(era, arm, "candidates", len(r_), "done")
    if era == "hist":                                                       # placebo: same count per fire day, random eligible rows
        rS, _, _, _, _ = sys_rows(["E1", "CF_UP"], lo, hi, hx)
        per_day = pd.Series(day[rS]).value_counts()
        pool = np.flatnonzero(bk.ok & np.isfinite(bk.atrp) & (Dd >= lo) & (Dd <= hi) & (he <= hx) & (np.arange(N) + 1 < bk.ends_of))
        pday = day[pool]; order = np.argsort(pday, kind="stable"); pool, pday = pool[order], pday[order]; st_ = np.searchsorted(pday, np.arange(D + 1))
        prng = np.random.default_rng(SPEC["seed"] + 777)
        for dr in range(5):
            pick = []
            for d_, k_ in per_day.items():
                a, b = st_[d_], st_[d_ + 1]
                if b > a: pick.append(pool[a + prng.choice(b - a, size=min(k_, b - a), replace=False)])
            r_, R_, x_, s_, _ = prep(np.concatenate(pick), lo, hi, hx)
            for sd in SEEDS:
                q = one(r_, R_, x_, s_, LIMIT_VT, lo, HHE, sd, 0, wins, {}, "PLACEBO"); q["draw"] = dr; recs.append(q)
            log("placebo draw", dr, "rows", len(r_))
DH, DQ = pd.DataFrame(recs), pd.DataFrame(prod)
DH.drop(columns=["yearly"]).to_csv(f"{H}/runs_hist.csv", index=False); DQ.drop(columns=["yearly"]).to_csv(f"{H}/runs_prod.csv", index=False)
# SPY buy-and-hold
sc = spy.reindex(days).ffill().to_numpy()
spy_m = {}
for w, (a, b) in {**WINS, **CRI, "HOLDOUT": (PLO, PHI), "Y2022": ("2022-01-01", "2022-12-31")}.items():
    m = seg(sc, 0, a, b)
    if m: spy_m[w] = {k: round(v, 3) for k, v in m.items()}
res["SPY"] = spy_m


def paired(df, w, arm, ref="BASE"):
    a = df[df.arm == arm].sort_values(["seed", "off"]).reset_index(drop=True); b = df[df.arm == ref].sort_values(["seed", "off"]).reset_index(drop=True)
    if arm == "PLACEBO":
        return {"sharpe_med": round(float(a[f"{w}_sharpe"].median()), 3), "maxdd_med": round(float(a[f"{w}_maxdd"].median()), 2), "cagr_med": round(float(a[f"{w}_cagr"].median()), 2),
                "sharpe_p10_p90": [round(float(a[f"{w}_sharpe"].quantile(q)), 3) for q in (0.1, 0.9)]}
    return {"sharpe_better": int((a[f"{w}_sharpe"] > b[f"{w}_sharpe"]).sum()), "runs": int(len(a)),
            "sharpe_med": [round(float(a[f"{w}_sharpe"].median()), 3), round(float(b[f"{w}_sharpe"].median()), 3)],
            "d_maxdd_med": round(float((a[f"{w}_maxdd"] - b[f"{w}_maxdd"]).median()), 2), "maxdd_med": [round(float(a[f"{w}_maxdd"].median()), 2), round(float(b[f"{w}_maxdd"].median()), 2)],
            "cagr_med": [round(float(a[f"{w}_cagr"].median()), 2), round(float(b[f"{w}_cagr"].median()), 2)], "slots_used_med": round(float(a.slots_used.median()), 2)}


pm, pv = paired(DH, "MINE", "SYS"), paired(DH, "VERIFY", "SYS")
if pm["sharpe_better"] < 25:
    h1 = "STOP"
elif all(p["sharpe_better"] >= 40 and p["d_maxdd_med"] >= 5 for p in (pm, pv)):
    h1 = "BETTER"
elif all(p["sharpe_better"] <= 10 for p in (pm, pv)):
    h1 = "WORSE"
else:
    h1 = "NO_CLEAR_DIFFERENCE"
h2 = "STOP" if h1 == "STOP" else ("PASS" if all(DH[DH.arm == "SYS"][f"{w}_sharpe"].median() >= spy_m[w]["sharpe"] for w in WINS) else "FAIL")
overall = "STOP (first test)" if h1 == "STOP" else ("SUPPORTED" if (h1 == "BETTER" and h2 == "PASS") else ("PARTIAL" if (h1 == "BETTER") != (h2 == "PASS") else "NULL"))
res["H1"] = {"MINE": pm, "VERIFY": pv, "verdict": h1}
res["H2"] = {w: {"SYS_sharpe_med": round(float(DH[DH.arm == "SYS"][f"{w}_sharpe"].median()), 3), "SPY_sharpe": spy_m[w]["sharpe"],
                 "SYS_maxdd_med": round(float(DH[DH.arm == "SYS"][f"{w}_maxdd"].median()), 2), "SPY_maxdd": spy_m[w]["maxdd"],
                 "SYS_cagr_med": round(float(DH[DH.arm == "SYS"][f"{w}_cagr"].median()), 2), "SPY_cagr": spy_m[w]["cagr"]} for w in WINS}
res["H2"]["verdict"] = h2
res["arms_vs_BASE"] = {arm: {w: paired(DH, w, arm) for w in WINS} for arm in ["SYS", *[a for a in ARMS if a != "SYS"], "PLACEBO"]}
res["arms_vs_SYS"] = {arm: {w: paired(DH, w, arm, "SYS") for w in WINS} for arm in [a for a in ARMS if a != "SYS"]}
res["holdout"] = {arm: paired(DQ, "HOLDOUT", arm) for arm in ARMS}
res["crisis_ret_med"] = {arm: {w: round(float(DH[DH.arm == arm][f"{w}_ret"].median()), 2) for w in CRI} for arm in ["BASE", *ARMS]}
res["crisis_ret_med"]["SPY"] = {w: spy_m[w]["ret"] for w in CRI if w in spy_m}
res["Y2022_ret_med"] = {arm: round(float(DQ[DQ.arm == arm]["Y2022_ret"].median()), 2) for arm in ["BASE", *ARMS]}
res["yearly_median_ret"] = {arm: {**pd.DataFrame(list(DH[DH.arm == arm].yearly)).median().round(2).to_dict(), **pd.DataFrame(list(DQ[DQ.arm == arm].yearly)).median().round(2).to_dict()} for arm in ["BASE", *ARMS]}
res["verdict"] = {"H1": h1, "H2": h2, "SYSTEM_V1": overall}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("H1", h1, pm, pv); log("H2", h2, res["H2"]); log("SYSTEM_V1", overall)
