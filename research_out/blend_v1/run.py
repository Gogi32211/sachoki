"""BLEND_V1 — sealed run (engine = research_out/system_v1/run.py up to its arms, copied); SYSTEM_V1 docstring follows:
SYSTEM_V1 — sealed account-level run (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/system_v1/run.py <seal16>
Engine (sim, account, seg, one, regime inputs) copied from research_out/regime_expo_v1/run.py; the only change is the same-day order key (prio)."""
import os, sys, json, hashlib, time, glob, gzip
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); SYSD = os.path.join(ROOT, "research_out", "system_v1")
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL   # BLEND_V1 seal
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from numba import njit
from analytics import paths
from analytics.engine import Store
from analytics.n44_why import default_signals
from book2 import Book21

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{SYSD}/spec.json")); BSPEC = json.load(open(f"{H}/spec.json")); S = 0.0015; MAX_SEC = 0.40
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
C = pd.read_parquet(f"{SYSD}/data/cands.parquet"); assert int(C.row.max()) < N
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

# ── equity paths (curves kept) ──
sc_all = spy.reindex(days).ffill().to_numpy()
def path(rows, R, xb, sec, limit, lo, hi, sd, off, prio=None):
    cal_lo, cal_hi = int(np.searchsorted(days, lo)), int(np.searchsorted(days, hi, side="right") - 1)
    cv, _, _ = account(rows, R, xb, sec, limit, cal_lo, cal_hi, sd, off, prio)
    return cal_lo, cv


def blend_stats(cal_lo, cv, w_spy, lo, hi):
    i0 = max(np.searchsorted(days, lo) - cal_lo, 0); i1 = np.searchsorted(days, hi, side="right") - cal_lo
    sat = cv[i0:i1]; sp = sc_all[cal_lo + i0: cal_lo + i1]; dd_ = days[cal_lo + i0: cal_lo + i1]
    k = np.isfinite(sat) & np.isfinite(sp); sat, sp, dd_ = sat[k], sp[k], dd_[k]
    if len(sat) < 60: return None
    rs, rp = sat[1:] / sat[:-1] - 1, sp[1:] / sp[:-1] - 1
    mend = np.r_[pd.Series(dd_).str[:7].to_numpy()[1:] != pd.Series(dd_).str[:7].to_numpy()[:-1], False]   # last day of a month
    out = {"corr": float(np.corrcoef(rs, rp)[0, 1])}
    def ms(r):
        v = np.cumprod(1 + r); yrs = len(r) / 252
        return {"sharpe": float(r.mean() / r.std() * np.sqrt(252)), "maxdd": float((v / np.maximum.accumulate(v) - 1).min() * 100), "cagr": float((v[-1] ** (1 / yrs) - 1) * 100)}
    out["SPY"] = ms(rp); out["SAT"] = ms(rs)
    for nm, w in (("B70", w_spy[0]), ("B50", w_spy[1])):
        a, b = w, 1 - w; br = np.empty(len(rs))
        for t in range(len(rs)):
            a1, b1 = a * (1 + rp[t]), b * (1 + rs[t]); tot = a1 + b1; br[t] = tot / (a + b) - 1
            if mend[t + 1] if t + 1 < len(mend) else False:
                ta, tb = tot * w, tot * (1 - w); cost = 0.0005 * (abs(ta - a1) + abs(tb - b1)); tot -= cost
                br[t] = tot / (a + b) - 1; a, b = tot * w, tot * (1 - w)
            else:
                a, b = a1, b1
        m = ms(br); kk = br.std() / rp.std(); m["spy_volmatched_maxdd"] = ms(rp * kk)["maxdd"]; m["k"] = float(kk)
        out[nm] = m
    return out


WINS = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31")}
W = (0.70, 0.50); LIMIT_VT, LIMIT_10 = LIMIT["R2_VOLTARGET"], LIMIT["BASE"]
HLO, HHI, HHE = "2004-01-02", "2021-09-30", "2021-12-31"; PLO, PHI = "2022-01-03", str(days[-1])
recs = []
def run_arm(arm, rows, R, xb, sec, limit, prio, lo, hx, hiw, wins, seeds_offs, extra=None):
    for sd, off in seeds_offs:
        cl, cv = path(rows, R, xb, sec, limit, lo, hiw, sd, off, prio)
        for w, (a, b) in wins.items():
            s = blend_stats(cl, cv, W, a, b)
            if s: recs.append({"arm": arm, "seed": sd, "off": off, "win": w, **(extra or {}), "corr": s["corr"],
                               **{f"{x}_{k}": v for x in ("SPY", "SAT", "B70", "B50") for k, v in s[x].items()}})
SO = [(sd, off) for sd in SEEDS for off in OFFS]
for era, (lo, hi, hx, wins) in {"hist": (HLO, HHI, HHE, WINS), "prod": (PLO, PHI, PHI, {"HOLDOUT": (PLO, PHI)})}.items():
    hiw = HHE if era == "hist" else PHI
    r_, R_, x_, s_, p_ = sys_rows(["E1", "CF_UP"], lo, hi, hx); run_arm("SYS", r_, R_, x_, s_, LIMIT_VT, p_, lo, hx, hiw, wins, SO); log(era, "SYS paths done", len(r_))
    names = default_signals() if era == "hist" else [n for n in st.meta["names"] if n.startswith("EDGEP:")]
    rb = np.unique(np.concatenate([st.atom_rows(n) for n in names])); rB, RB, xB, sB, _ = prep(rb, lo, hi, hx)
    run_arm("BASE", rB, RB, xB, sB, LIMIT_10, None, lo, hx, hiw, wins, SO); log(era, "BASE paths done")
    if era == "hist":                                                        # SYSTEM_V1's placebo, identical draws
        per_day = pd.Series(day[r_]).value_counts()
        pool = np.flatnonzero(bk.ok & np.isfinite(bk.atrp) & (Dd >= lo) & (Dd <= hi) & (he <= hx) & (np.arange(N) + 1 < bk.ends_of))
        pday = day[pool]; order = np.argsort(pday, kind="stable"); pool, pday = pool[order], pday[order]; st_ = np.searchsorted(pday, np.arange(D + 1))
        prng = np.random.default_rng(SPEC["seed"] + 777)
        for dr in range(5):
            pick = []
            for d_, k_ in per_day.items():
                a, b = st_[d_], st_[d_ + 1]
                if b > a: pick.append(pool[a + prng.choice(b - a, size=min(k_, b - a), replace=False)])
            rP, RP, xP, sP, _ = prep(np.concatenate(pick), lo, hi, hx)
            run_arm("PLACEBO", rP, RP, xP, sP, LIMIT_VT, None, lo, hx, hiw, wins, [(sd, 0) for sd in SEEDS], {"draw": dr})
        log("placebo paths done")
DF = pd.DataFrame(recs); DF.to_csv(f"{H}/paths.csv", index=False)
BSEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
res = {"name": BSPEC["name"], "seal": BSEAL, "run": time.strftime("%FT%T")}
def summ(arm, w, b):
    x = DF[(DF.arm == arm) & (DF.win == w)]
    if x.empty: return None
    return {"paths": int(len(x)), "corr_med": round(float(x["corr"].median()), 3), "SAT_sharpe_med": round(float(x.SAT_sharpe.median()), 3),
            "sharpe_med": round(float(x[f"{b}_sharpe"].median()), 3), "SPY_sharpe": round(float(x.SPY_sharpe.median()), 3),
            "sharpe_better_n": int((x[f"{b}_sharpe"] > x.SPY_sharpe).sum()),
            "maxdd_med": round(float(x[f"{b}_maxdd"].median()), 2), "spy_volmatched_maxdd_med": round(float(x[f"{b}_spy_volmatched_maxdd"].median()), 2),
            "d_dd_vs_volmatched_med": round(float((x[f"{b}_maxdd"] - x[f"{b}_spy_volmatched_maxdd"]).median()), 2),
            "SPY_maxdd": round(float(x.SPY_maxdd.median()), 2), "cagr_med": round(float(x[f"{b}_cagr"].median()), 2), "SPY_cagr": round(float(x.SPY_cagr.median()), 2),
            "k_med": round(float(x[f"{b}_k"].median()), 3)}
for arm in ("SYS", "BASE", "PLACEBO"):
    res[arm] = {b: {w: summ(arm, w, b) for w in ("MINE", "VERIFY", "HOLDOUT")} for b in ("B70", "B50")}
ver = {}
for h, b in (("H1", "B70"), ("H2", "B50")):
    m, v = res["SYS"][b]["MINE"], res["SYS"][b]["VERIFY"]
    if h == "H1" and m["sharpe_better_n"] < 25:
        ver = {"H1": "STOP (first test)", "H2": "STOP (first test)"}; break
    sh = all(x["sharpe_better_n"] >= 40 for x in (m, v)); dd = all(x["d_dd_vs_volmatched_med"] >= 5 for x in (m, v))
    ver[h] = "SUPPORTED" if (sh and dd) else ("WEAK" if sh else "NULL")
res["verdict"] = ver
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
for arm in ("SYS", "BASE", "PLACEBO"):
    for b in ("B70", "B50"):
        for w in ("MINE", "VERIFY", "HOLDOUT"):
            if res[arm][b][w]: log(arm, b, w, res[arm][b][w])
log("VERDICT", ver)
