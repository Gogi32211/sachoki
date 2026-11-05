"""STOP_WIDE_ACCT_V1 — sealed account-level run (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/stop_wide_acct_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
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
SPEC = json.load(open(f"{H}/spec.json")); S = 0.0015; SLOTS = 10; MAX_SEC = 0.40
V = {"BOOK": (1, 0.15, 1, 0, 0), "F20": (1, 0.20, 1, 0, 0), "F25": (1, 0.25, 1, 0, 0)}
SEEDS = [SPEC["seed"] + k for k in range(10)]; OFFS = [0, 5, 10, 15, 20]


# exit engine copied verbatim from research_out/stop_map_v1/test.py (STOP_MAP_V1, seal 95401c9abf3b09af)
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


st = Store.get(); days = np.asarray(st.days); N = st.N; day = np.asarray(st.day).astype(np.int64)
bk = Book21(first="2004-01-02", last=str(days[-1]), hist=paths.BARS); assert bk.n == N
Dd = bk.D; he = bk.horizon_end; c = bk.c
smap = json.load(open(os.path.join(ROOT, "data", "sector_map.json")))
sym = bk.B.sym.astype(str).str.split("~").str[0].to_numpy()


def cands(names, lo, hi, he_max):
    r = np.unique(np.concatenate([st.atom_rows(n) for n in names]))
    r = r[bk.ok[r] & np.isfinite(bk.atrp[r]) & (Dd[r] >= lo) & (Dd[r] <= hi) & (he[r] <= he_max) & (r + 1 < bk.ends_of[r])]
    return r


def prepare(rows):
    out = {}
    for v, p in V.items():
        R, XB, WHY = sim(bk.o, bk.h, bk.l, bk.c, bk.atrp, rows, bk.ends_of, S, *p)
        out[v] = (R, rows + XB, WHY)
    ok = np.ones(len(rows), bool)
    for v in V:
        ok &= np.isfinite(out[v][0])
    rows = rows[ok]; out = {v: (a[ok], b[ok], w[ok]) for v, (a, b, w) in out.items()}
    sec = np.array([smap.get(s, "?" + s) or "?" + s for s in sym[rows]]); _, sec_id = np.unique(sec, return_inverse=True)
    return rows, out, sec_id


def account(rows, R, xbar, sec_id, cal_lo, cal_hi, seed, offset):
    """book_equal: 10 equal slots of booked equity, one per ticker, sector <= 40 %; exits booked first, then entries at the
    entry open, then mark-to-market at the close. Returns the daily MTM curve over calendar days cal_lo..cal_hi."""
    ent = day[rows + 1]; xd = day[xbar]; tkr = np.asarray(st.tid)[rows]
    tb = np.random.default_rng(seed).random(len(rows)); o = np.lexsort((tb, ent)); starts = np.searchsorted(ent[o], np.arange(cal_lo, cal_hi + 2))
    booked = 1.0; open_ = {}; by_exit = {}; held = set(); secv = {}; curve = np.full(cal_hi - cal_lo + 1, np.nan)
    taken = 0; stopped = 0
    for t in range(cal_lo + offset, cal_hi + 1):
        for k in by_exit.pop(t, ()):
            p = open_.pop(k); booked += p[1] * R[k] / 100.0; secv[p[3]] -= p[2]; held.discard(p[4])
        i0, i1 = starts[t - cal_lo], starts[t - cal_lo + 1]; same_day = []
        for k in o[i0:i1]:
            if len(open_) >= SLOTS:
                break
            if tkr[k] in held:
                continue
            val = booked / SLOTS; s_ = sec_id[k]
            if secv.get(s_, 0.0) + val > MAX_SEC * booked + 1e-12:
                continue
            e0 = bk.o[rows[k] + 1]; sh = val / e0
            open_[k] = [sh, sh * e0 * (1 + S), val, s_, tkr[k], rows[k] + 1]
            held.add(tkr[k]); secv[s_] = secv.get(s_, 0.0) + val; taken += 1
            if int(xd[k]) <= t:                         # stopped on the entry bar: booked at this session's close
                same_day.append(k)
            else:
                by_exit.setdefault(int(xd[k]), []).append(k)
        for k in same_day:
            p = open_.pop(k); booked += p[1] * R[k] / 100.0; secv[p[3]] -= p[2]; held.discard(p[4])
        mv = 0.0; bs = 0.0
        for k, p in open_.items():
            j = p[5]
            while j < xbar[k] and day[j + 1] <= t:
                j += 1
            p[5] = j; mv += p[0] * c[j]; bs += p[1]
        curve[t - cal_lo] = booked - bs + mv
    return curve, taken


def seg(curve, cal_lo, lo, hi):
    i0 = max(np.searchsorted(days, lo) - cal_lo, 0); i1 = np.searchsorted(days, hi, side="right") - cal_lo
    C = curve[i0:i1]; C = C[np.isfinite(C)]
    if len(C) < 30:
        return None
    r = C[1:] / C[:-1] - 1; yrs = len(C) / 252
    return {"sharpe": float(r.mean() / r.std() * np.sqrt(252)) if r.std() > 0 else np.nan, "maxdd": float((C / np.maximum.accumulate(C) - 1).min() * 100),
            "cagr": float(((C[-1] / C[0]) ** (1 / yrs) - 1) * 100), "ret": float((C[-1] / C[0] - 1) * 100)}


def run_block(rows, out, sec_id, lo, hi, wins, crises):
    cal_lo, cal_hi = int(np.searchsorted(days, lo)), int(np.searchsorted(days, hi, side="right") - 1)
    recs = []
    for sd in SEEDS:
        for off in OFFS:
            for v in V:
                R, xb, why = out[v]; cv, n = account(rows, R, xb, sec_id, cal_lo, cal_hi, sd, off)
                rec = {"seed": sd, "off": off, "v": v, "trades": n}
                for w, (a, b) in {**wins, **crises}.items():
                    m = seg(cv, cal_lo, a, b)
                    if m:
                        rec.update({f"{w}_{k}": round(x, 4) for k, x in m.items()})
                yr = {}
                for y in range(int(lo[:4]), int(hi[:4]) + 1):
                    m = seg(cv, cal_lo, f"{y}-01-01", f"{y}-12-31")
                    if m:
                        yr[y] = round(m["ret"], 2)
                rec["yearly"] = yr; recs.append(rec)
        log("seed", sd, "done")
    return pd.DataFrame(recs)


def paired(df, w, v):
    a = df[df.v == v].sort_values(["seed", "off"]).reset_index(drop=True); b = df[df.v == "BOOK"].sort_values(["seed", "off"]).reset_index(drop=True)
    return {"sharpe_better": int((a[f"{w}_sharpe"] > b[f"{w}_sharpe"]).sum()), "runs": int(len(a)),
            "sharpe_med": [round(float(a[f"{w}_sharpe"].median()), 3), round(float(b[f"{w}_sharpe"].median()), 3)],
            "d_maxdd_med": round(float((a[f"{w}_maxdd"] - b[f"{w}_maxdd"]).median()), 2), "maxdd_med": [round(float(a[f"{w}_maxdd"].median()), 2), round(float(b[f"{w}_maxdd"].median()), 2)],
            "d_cagr_med": round(float((a[f"{w}_cagr"] - b[f"{w}_cagr"]).median()), 2), "cagr_med": [round(float(a[f"{w}_cagr"].median()), 2), round(float(b[f"{w}_cagr"].median()), 2)]}


res = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T")}
SIG = default_signals()
rh = cands(SIG, "2004-01-02", "2021-09-30", "2021-12-31"); rh, outh, sech = prepare(rh); log("hist candidates", len(rh))
WINS = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31")}
CRI = {"Y2008": ("2008-01-01", "2008-12-31"), "GFC": ("2007-10-01", "2009-06-30"), "COVID": ("2020-02-19", "2020-04-30"), "Y2020": ("2020-01-01", "2020-12-31")}
dh = run_block(rh, outh, sech, "2004-01-02", "2021-12-31", WINS, CRI)
ep = [n for n in st.meta["names"] if n.startswith("EDGEP:")]
rp = cands(ep, "2022-01-03", str(days[-1]), str(days[-1])); rp, outp, secp = prepare(rp); log("prod candidates", len(rp))
dp = run_block(rp, outp, secp, "2022-01-03", str(days[-1]), {"HOLDOUT": ("2022-01-03", str(days[-1]))}, {"Y2022": ("2022-01-01", "2022-12-31")})
dh.to_csv(f"{H}/runs_hist.csv", index=False); dp.to_csv(f"{H}/runs_prod.csv", index=False)
res["candidates"] = {"hist": int(len(rh)), "prod": int(len(rp))}
res["trade_profile"] = {v: {"stopped_pct": round(float((outh[v][2] > 0).mean() * 100), 1), "hold_mean": round(float((outh[v][1] - rh).mean()), 1), "mean_R": round(float(outh[v][0].mean()), 3)} for v in V}
verdict = {}
for v in ("F20", "F25"):
    pm, pv = paired(dh, "MINE", v), paired(dh, "VERIFY", v); ph = paired(dp, "HOLDOUT", v)
    crisis = {w: {"V_med": round(float(dh[dh.v == v][f"{w}_ret"].median()), 2), "BOOK_med": round(float(dh[dh.v == "BOOK"][f"{w}_ret"].median()), 2),
                  "V_dd": round(float(dh[dh.v == v][f"{w}_maxdd"].median()), 2), "BOOK_dd": round(float(dh[dh.v == "BOOK"][f"{w}_maxdd"].median()), 2)} for w in CRI}
    crisis["Y2022"] = {"V_med": round(float(dp[dp.v == v]["Y2022_ret"].median()), 2), "BOOK_med": round(float(dp[dp.v == "BOOK"]["Y2022_ret"].median()), 2)}
    if pm["sharpe_better"] < 25:
        vd = "STOP"
    elif all(p["sharpe_better"] >= 40 and p["d_maxdd_med"] >= -3 and p["d_cagr_med"] > 0 for p in (pm, pv)):
        vd = "BETTER"
    elif all(p["sharpe_better"] <= 10 for p in (pm, pv)) or any(p["d_maxdd_med"] < -5 for p in (pm, pv)):
        vd = "WORSE"
    else:
        vd = "NO_CLEAR_DIFFERENCE"
    res[v] = {"MINE": pm, "VERIFY": pv, "HOLDOUT": ph, "crisis": crisis, "verdict": vd}; verdict[v] = vd; log(v, vd, pm, pv, ph)
yrs = {}
for v in V:
    Y = pd.DataFrame(list(dh[dh.v == v].yearly)); Yp = pd.DataFrame(list(dp[dp.v == v].yearly))
    yrs[v] = {**Y.median().round(2).to_dict(), **Yp.median().round(2).to_dict()}
res["yearly_median_ret"] = yrs; res["verdict"] = verdict
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("done", verdict)
