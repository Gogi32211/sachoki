"""SPY15_FWD_V1 — the forward read (ONCE). usage (repo root):
    backend/.venv/bin/python research_out/spy15_fwd_v1/read.py <seal16>          (refuses before read_on_or_after; writes READ_LEDGER.json)
    backend/.venv/bin/python research_out/spy15_fwd_v1/read.py --dry LO HI        (pre-seal dry run on PAST production fires)
Engine = research_out/reserve_mass_v1/run.py (RESERVE_MASS_V1, c60b7de6f18d639f) — exit sim, candidate stream, account loop with SPY sleeve, metrics."""
import os, sys, json, hashlib, time, glob, gzip
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
DRY = sys.argv[1] == "--dry"
if DRY:
    LO, HI = sys.argv[2], sys.argv[3]; HALVES = None
else:
    SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
    SPEC_F = json.load(open(f"{H}/spec.json")); W = SPEC_F["windows"]; LO, HI = W["FORWARD"]; HALVES = W["halves"]
    assert time.strftime("%Y-%m-%d") >= W["read_on_or_after"], "too early"
    assert not os.path.exists(f"{H}/READ_LEDGER.json"), "already read"
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from numba import njit
from analytics import paths
from analytics.engine import Store
from book2 import Book21

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S = 0.0015; MAX_SEC = 0.40
SEEDS = [20261124 + k for k in range(10)]; OFFS = [0, 5, 10, 15, 20]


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


# ── SPY open / close (Massive grouped daily) ──
po, pc = {}, {}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    for r in json.load(gzip.open(p)):
        if r["T"] == "SPY":
            d_ = os.path.basename(p)[:10]; po[d_] = r["o"]; pc[d_] = r["c"]; break
spyC = pd.Series(pc).sort_index().reindex(days).ffill().to_numpy(float)
spyO = pd.Series(po).sort_index().reindex(days).to_numpy(float); spyO = np.where(np.isfinite(spyO), spyO, np.r_[np.nan, spyC[:-1]])
log("SPY", len(pc), min(pc), max(pc), "missing lake days", int(np.isnan(spyC).sum()))
SPY_COST = 0.0005


def mass_days(rows):
    """MASS signal day t: candidate count ≥ p90 of the previous 250 days (≥ 120 days) — known at the close of t."""
    cnt = pd.Series(np.bincount(day[rows], minlength=D).astype(float))
    thr = cnt.shift(1).rolling(250, min_periods=120).quantile(0.9)
    m = (cnt >= thr) & thr.notna() & (cnt > 0)
    return m.to_numpy(), cnt.to_numpy(), thr.to_numpy()


def cap_from(mass):
    cap = np.full(D, 7, dtype=np.int64); cap[1:][mass[:-1]] = 10       # entry day t+1 after a mass signal day t
    return cap


def cands(names, lo, hi, he_max):
    r0 = np.unique(np.concatenate([st.atom_rows(n) for n in names]))
    r0 = r0[bk.ok[r0] & np.isfinite(bk.atrp[r0])]
    r = r0[(Dd[r0] >= lo) & (Dd[r0] <= hi) & (he[r0] <= he_max) & (r0 + 1 < bk.ends_of[r0])]
    R, XB, _ = sim(bk.o, bk.h, bk.l, bk.c, bk.atrp, r, bk.ends_of, S, 1, 0.15, 1, 0, 0)
    k = np.isfinite(R); r, R, XB = r[k], R[k], XB[k]
    sec = np.array([smap.get(s, "?" + s) or "?" + s for s in sym[r]]); _, sec_id = np.unique(sec, return_inverse=True)
    return r, R, r + XB, sec_id, r0


def account(rows, R, xbar, sec_id, cap, frac, spy_on, cal_lo, cal_hi, seed, offset):
    ent = day[rows + 1]; xd = day[xbar]; tkr = tid_all[rows]
    rng = np.random.default_rng(seed); tb = rng.random(len(rows)); o = np.lexsort((tb, ent)); starts = np.searchsorted(ent[o], np.arange(cal_lo, cal_hi + 2))
    booked = 1.0; open_ = {}; by_exit = {}; held = set(); secv = {}; curve = np.full(cal_hi - cal_lo + 1, np.nan); used = []; spyw = []
    bsum = [0.0]; spy_sh = 0.0; ref = np.nan; rel_days = 0; rel_fills = 0
    def close_pos(k, ret):
        nonlocal booked
        p = open_.pop(k); booked += p[1] * ret / 100.0; secv[p[3]] -= p[2]; held.discard(p[4]); bsum[0] -= p[1]
    for t in range(cal_lo + offset, cal_hi + 1):
        if spy_on and spy_sh and np.isfinite(spyO[t]) and np.isfinite(ref):
            booked += spy_sh * (spyO[t] - ref); ref = spyO[t]
        for k in by_exit.pop(t, ()):
            if k in open_:
                close_pos(k, R[k])
        L = int(cap[t]); n0 = len(open_)
        same_day = []
        for k in o[starts[t - cal_lo]:starts[t - cal_lo + 1]]:
            if len(open_) >= L:
                break
            if tkr[k] in held:
                continue
            val = booked * frac / 10; s_ = sec_id[k]
            if secv.get(s_, 0.0) + val > MAX_SEC * booked + 1e-12:
                continue
            e0 = o_[rows[k] + 1]; sh = val / e0
            open_[k] = [sh, sh * e0 * (1 + S), val, s_, tkr[k], rows[k] + 1]; held.add(tkr[k]); secv[s_] = secv.get(s_, 0.0) + val; bsum[0] += sh * e0 * (1 + S)
            if int(xd[k]) <= t:
                same_day.append(k)
            else:
                by_exit.setdefault(int(xd[k]), []).append(k)
        if L > 7 and cap is not None:
            rel_days += 1; rel_fills += max(len(open_) - max(n0, 7), 0)
        for k in same_day:
            close_pos(k, R[k])
        if spy_on and np.isfinite(spyO[t]):
            tgt = max(booked - bsum[0], 0.0); cur = spy_sh * spyO[t]
            if abs(tgt - cur) > 0.01 * booked:
                booked -= abs(tgt - cur) * SPY_COST; spy_sh = tgt / spyO[t]
            ref = spyO[t]
        if spy_on and spy_sh and np.isfinite(spyC[t]):
            booked += spy_sh * (spyC[t] - ref); ref = spyC[t]
        mv = 0.0; bs = 0.0
        for k, p in open_.items():
            j = p[5]
            while j < xbar[k] and day[j + 1] <= t:
                j += 1
            p[5] = j; mv += p[0] * c[j]; bs += p[1]
        eq = booked - bs + mv; curve[t - cal_lo] = eq; used.append(len(open_))
        spyw.append((spy_sh * spyC[t] / eq) if (spy_on and eq > 0 and np.isfinite(spyC[t])) else 0.0)
    return curve, float(np.mean(used)), float(np.mean(spyw)), (rel_fills / rel_days if rel_days else np.nan)


def seg(curve, cal_lo, lo, hi):
    i0 = max(np.searchsorted(days, lo) - cal_lo, 0); i1 = np.searchsorted(days, hi, side="right") - cal_lo
    C = curve[i0:i1]; C = C[np.isfinite(C)]
    if len(C) < 30:
        return None
    r = C[1:] / C[:-1] - 1; yrs = len(C) / 252
    return {"sharpe": float(r.mean() / r.std() * np.sqrt(252)) if r.std() > 0 else np.nan, "maxdd": float((C / np.maximum.accumulate(C) - 1).min() * 100),
            "cagr": float(((C[-1] / C[0]) ** (1 / yrs) - 1) * 100), "ret": float((C[-1] / C[0] - 1) * 100)}



W_SPY = 0.15; CAP10 = np.full(D, 10, dtype=np.int64)
assert str(days[-1]) >= HI, f"lake ends {days[-1]} < {HI}"
rp, Rp, xp, sp, _ = cands([n for n in st.meta["names"] if n.startswith("EDGEP:")], LO, HI, "9999-12-31"); log("candidates", len(rp), LO, HI)
segs = {"FULL": (LO, HI), **({f"H{i+1}": tuple(h) for i, h in enumerate(HALVES)} if HALVES else {})}
recs = []
for sd in SEEDS:
    for off in OFFS:
        for arm, frac, on in (("BASE", 1.0, False), ("BLEND15", 1.0 - W_SPY, True)):
            cal_lo, cal_hi = int(np.searchsorted(days, LO)), int(np.searchsorted(days, HI, side="right") - 1)
            cv, mu, sw, _ = account(rp, Rp, xp, sp, CAP10, frac, on, cal_lo, cal_hi, sd, off)
            rec = {"arm": arm, "seed": sd, "off": off, "slots_used": round(mu, 2), "spy_w": round(sw, 4)}
            for w, (a, b) in segs.items():
                m = seg(cv, cal_lo, a, b)
                if m:
                    rec.update({f"{w}_{k}": round(x, 4) for k, x in m.items()})
            recs.append(rec)
Dd_ = pd.DataFrame(recs)
A = Dd_[Dd_.arm == "BLEND15"].sort_values(["seed", "off"]).reset_index(drop=True); B = Dd_[Dd_.arm == "BASE"].sort_values(["seed", "off"]).reset_index(drop=True)
out = {"window": [LO, HI], "candidates": int(len(rp)), "spy_w_med": round(float(A.spy_w.median()), 3)}
for w in segs:
    if f"{w}_sharpe" not in A:
        continue
    d = A[f"{w}_sharpe"] - B[f"{w}_sharpe"]
    out[w] = {"sharpe_med": [round(float(A[f"{w}_sharpe"].median()), 3), round(float(B[f"{w}_sharpe"].median()), 3)], "d_sharpe_med": round(float(d.median()), 3),
              "better": int((d > 0).sum()), "runs": int(len(d)), "d_maxdd_med": round(float((A[f"{w}_maxdd"] - B[f"{w}_maxdd"]).median()), 2),
              "d_cagr_med": round(float((A[f"{w}_cagr"] - B[f"{w}_cagr"]).median()), 2), "maxdd_med": [round(float(A[f"{w}_maxdd"].median()), 2), round(float(B[f"{w}_maxdd"].median()), 2)]}
i0, i1 = int(np.searchsorted(days, LO)), int(np.searchsorted(days, HI, side="right")); C = spyC[i0:i1]; r = C[1:] / C[:-1] - 1
out["SPY_buy_hold_sharpe"] = round(float(r.mean() / r.std() * np.sqrt(252)), 3)
if not DRY:
    F = out["FULL"]; halves_ok = all(out[h]["d_sharpe_med"] > 0 for h in ("H1", "H2") if h in out)
    if F["d_sharpe_med"] <= 0:
        v = "NULL (first test: median ΔSharpe ≤ 0)"
    elif F["better"] >= 40 and F["d_sharpe_med"] >= 0.05 and F["d_maxdd_med"] >= 0 and halves_ok:
        v = "CONFIRMED"
    elif F["better"] >= 35 and halves_ok:
        v = "WEAK"
    else:
        v = "NULL"
    out["verdict"] = v; out["seal"] = SEAL; out["read_at"] = time.strftime("%FT%T"); out["lake_last_day"] = str(days[-1])
    json.dump(out, open(f"{H}/READ_LEDGER.json", "w"), indent=1, ensure_ascii=False)
print(json.dumps(out, ensure_ascii=False))
