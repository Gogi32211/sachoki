"""E1_BOOK_FWD — forward read of the E1_BOOK_V1 account (engine copied from research_out/e1_book_v1/run.py). usage: read.py <seal16> · read.py --interim <seal16> · read.py --dry LO HI
E1_BOOK_V1 docstring follows:
E1_BOOK_V1 — sealed account run (engine setup + sim copied from research_out/system_v1/run.py; new fractional book). SYSTEM_V1 docstring follows:
SYSTEM_V1 — sealed account-level run (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/system_v1/run.py <seal16>
Engine (sim, account, seg, one, regime inputs) copied from research_out/regime_expo_v1/run.py; the only change is the same-day order key (prio)."""
import os, sys, json, hashlib, time, glob, gzip
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
MODE = "dry" if sys.argv[1] == "--dry" else ("interim" if sys.argv[1] == "--interim" else "final")
if MODE == "dry":
    FLO, FHI = sys.argv[2], sys.argv[3]; SEAL = None
else:
    SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[-1], SEAL
    FS = json.load(open(f"{H}/spec.json"))["windows"]
    if MODE == "interim":
        FLO, FHI = FS["interim_window"]; assert time.strftime("%Y-%m-%d") >= FS["interim_on_or_after"], "too early"
    else:
        FLO, FHI = FS["FORWARD"]; assert time.strftime("%Y-%m-%d") >= FS["read_on_or_after"], "too early"
        assert not os.path.exists(f"{H}/READ_LEDGER.json"), "already read"
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from numba import njit
from analytics import paths
from analytics.engine import Store
from analytics.n44_why import default_signals
from book2 import Book21

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(os.path.join(ROOT, "research_out", "system_v1", "spec.json"))); SYSD = os.path.join(ROOT, "research_out", "system_v1"); S = 0.0015; MAX_SEC = 0.40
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



last = str(days[-1]); ACC_HI = min(last, str(days[min(np.searchsorted(days, FHI, side="right") + 61, len(days) - 1)]))
E1 = pd.read_parquet(os.path.join(ROOT, "data", "e1_events.parquet")); E1 = E1[E1.e1.astype(bool)]
keymap = pd.Series(np.arange(N), index=pd.MultiIndex.from_arrays([bk.B.sym.astype(str).to_numpy(), Dd])); keymap = keymap[~keymap.index.duplicated()]
r = keymap.reindex(pd.MultiIndex.from_arrays([E1.ticker.astype(str).to_numpy(), E1.d.astype(str).str[:10].to_numpy()])).dropna().astype(np.int64).to_numpy()
r = np.unique(r); r = r[bk.ok[r] & np.isfinite(bk.atrp[r]) & (Dd[r] >= FLO) & (Dd[r] <= FHI) & (r + 1 < bk.ends_of[r])]
R, XB, _ = sim(bk.o, bk.h, bk.l, bk.c, bk.atrp, r, bk.ends_of, S, 1, 0.15, 1, 0, 0); k = np.isfinite(R); r, R, xb = r[k], R[k], (r + XB)[k]
spy_d = spy.reindex(days).ffill().to_numpy()
cal_lo, cal_hi = int(np.searchsorted(days, FLO)), int(np.searchsorted(days, ACC_HI, side="right") - 1)
out = {"mode": MODE, "window_fires": [FLO, FHI], "account_to": ACC_HI, "lake_last_day": last, "E1_events": int(len(r))}
sp = seg(spy_d, 0, FLO, ACC_HI); out["SPY"] = {k_: round(v, 3) for k_, v in sp.items()}
for ov, nm in ((True, "OVERLAY"), (False, "SLEEVE")):
    ms = []
    for sd in SEEDS:
        for off in OFFS:
            cv, mu = book(r, R, xb, 0.025, 40, ov, cal_lo, cal_hi, sd, off); m = seg(cv, cal_lo, FLO, ACC_HI)
            if m: ms.append({**m, "open": mu})
    M = pd.DataFrame(ms)
    out[nm] = {"sharpe_med": round(float(M.sharpe.median()), 3), "cagr_med": round(float(M.cagr.median()), 2), "maxdd_med": round(float(M.maxdd.median()), 2),
               "sharpe_gt_spy": int((M.sharpe > sp["sharpe"]).sum()), "paths": int(len(M)), "open_med": round(float(M.open.median()), 1)}
if MODE == "final":
    o_, s_ = out["OVERLAY"], out["SLEEVE"]
    out["verdict"] = {"H1_OVERLAY": "CONFIRMED" if (o_["sharpe_gt_spy"] >= 40 and o_["cagr_med"] > out["SPY"]["cagr"]) else ("WEAK" if o_["sharpe_med"] > out["SPY"]["sharpe"] else "NULL"),
                      "H2_SLEEVE": "CONFIRMED" if s_["sharpe_med"] >= out["SPY"]["sharpe"] else "NULL"}
print(json.dumps(out, indent=1))
if MODE == "final":
    out["seal"] = SEAL; out["read"] = time.strftime("%FT%T"); json.dump(out, open(f"{H}/READ_LEDGER.json", "w"), indent=1)
