"""VOLTGT_FWD_V1 — the forward read. usage: backend/.venv/bin/python research_out/voltgt_fwd_v1/read.py <seal16>
Refuses to run before the sealed read date. Engine copied verbatim from research_out/regime_expo_v1/run.py (seal 5f23e076021c7a71)."""
import os, sys, json, hashlib, time, glob, gzip
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]
assert time.strftime("%Y-%m-%d") >= W["read_on_or_after"], f"forward read not before {W['read_on_or_after']}"
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from numba import njit
from analytics import paths
from analytics.engine import Store
from book2 import Book21

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S = 0.0015; MAX_SEC = 0.40; SEEDS = [SPEC["seed"] + k for k in range(10)]; OFFS = [0, 5, 10, 15, 20]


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


def account(rows, R, xbar, sec_id, limit, cal_lo, cal_hi, seed, offset):
    ent = day[rows + 1]; xd = day[xbar]; tkr = tid_all[rows]
    rng = np.random.default_rng(seed); tb = rng.random(len(rows)); o = np.lexsort((tb, ent)); starts = np.searchsorted(ent[o], np.arange(cal_lo, cal_hi + 2))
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


st = Store.get(); days = np.asarray(st.days); N = st.N; day = np.asarray(st.day).astype(np.int64); D = len(days); tid_all = np.asarray(st.tid)
bk = Book21(first="2004-01-02", last=str(days[-1]), hist=paths.BARS); assert bk.n == N
Dd = bk.D; he = bk.horizon_end; c = bk.c; o_ = bk.o
smap = json.load(open(os.path.join(ROOT, "data", "sector_map.json"))); sym = bk.B.sym.astype(str).str.split("~").str[0].to_numpy()
px = {}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz"))[-700:]:
    for r in json.load(gzip.open(p)):
        if r["T"] == "SPY":
            px[os.path.basename(p)[:10]] = r["c"]; break
spy = pd.Series(px).sort_index(); rv = (np.log(spy).diff().rolling(20).std() * np.sqrt(252)).reindex(days).ffill().to_numpy()
vt = np.where(np.isfinite(rv), np.round(10 * np.clip(0.16 / np.maximum(rv, 1e-9), 0.3, 1.0)), 10).astype(int)
LIMIT = {"BASE": np.full(D, 10), "VT": np.r_[10, vt[:-1]].astype(int)}
lo_s, hi_s = W["FORWARD"]
names = [n for n in st.meta["names"] if n.startswith("EDGEP:")]
r = np.unique(np.concatenate([st.atom_rows(n) for n in names]))
r = r[bk.ok[r] & np.isfinite(bk.atrp[r]) & (Dd[r] >= lo_s) & (Dd[r] <= hi_s) & (r + 1 < bk.ends_of[r])]
R, XB, _ = sim(bk.o, bk.h, bk.l, bk.c, bk.atrp, r, bk.ends_of, S, 1, 0.15, 1, 0, 0)
k = np.isfinite(R); rows, R, xb = r[k], R[k], (r + XB)[k]
assert (day[xb] <= D - 1).all()
sec = np.array([smap.get(s, "?" + s) or "?" + s for s in sym[rows]]); _, sec_id = np.unique(sec, return_inverse=True)
cal_lo, cal_hi = int(np.searchsorted(days, lo_s)), D - 1
win = slice(cal_lo, int(np.searchsorted(days, hi_s, side="right")))
restricted = float((LIMIT["VT"][win] < 10).mean())
log("candidates", len(rows), "restricted share", round(restricted, 3))
recs = []
for arm in ("BASE", "VT"):
    for sd in SEEDS:
        for off in OFFS:
            cv, mu, tr = account(rows, R, xb, sec_id, LIMIT[arm], cal_lo, cal_hi, sd, off)
            m = seg(cv, cal_lo, lo_s, str(days[-1])); recs.append({"arm": arm, "seed": sd, "off": off, "slots_used": mu, **m})
df = pd.DataFrame(recs); a = df[df.arm == "VT"].sort_values(["seed", "off"]).reset_index(drop=True); b = df[df.arm == "BASE"].sort_values(["seed", "off"]).reset_index(drop=True)
better = int((a.sharpe > b.sharpe).sum()); dmdd = float((a.maxdd - b.maxdd).median())
if restricted < 0.05:
    v = "INACTIVE"
elif better >= 35 and dmdd >= 0:
    v = "CONFIRMED"
elif better <= 15:
    v = "REFUTED"
else:
    v = "NO_CLEAR_DIFFERENCE"
out = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T"), "candidates": int(len(rows)), "restricted_share": round(restricted, 3),
       "min_slots": int(LIMIT["VT"][win].min()), "sharpe_better": better, "d_maxdd_med": round(dmdd, 2),
       "VT": {k_: round(float(a[k_].median()), 3) for k_ in ("sharpe", "maxdd", "cagr", "ret")}, "BASE": {k_: round(float(b[k_].median()), 3) for k_ in ("sharpe", "maxdd", "cagr", "ret")},
       "verdict": v}
df.to_csv(f"{H}/runs.csv", index=False); json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1); print(out)
