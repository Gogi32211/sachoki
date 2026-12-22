"""Shared measurement for RTH_VOL10_V1 (liquid, >= $8) and RTH_VOL10_SUB8_V1 (sub-$8). No hypothesis-specific choices live here
except what the two spec.json files state."""
import os, sys, json, time
import numpy as np, pandas as pd
RO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/hist_1d_v1")
from book2 import Book21, trail_v2, block_bound, day_bound, verdict_v3      # noqa: E402
from hbook import russell_recon_days                                          # noqa: E402

FIRST, LAST = "2022-01-03", "2026-10-28"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


def load():
    bk = Book21(first=FIRST, last=LAST)
    n = bk.n; same = np.r_[False, bk.tk[1:] == bk.tk[:-1]]
    vol = bk.B.volume.to_numpy(float); pv = np.r_[np.nan, vol[:-1]]; pv[~same] = np.nan
    bk.db_ratio = np.where(pv > 0, vol / pv, np.nan)
    F = pd.read_parquet(f"{RO}/rth_vol10_v1/data/svol.parquet")
    F = F[(F.d >= FIRST) & (F.d <= LAST)]
    ix = bk.rows_of("sym", F.sym.to_numpy(), F.d.to_numpy()); F = F[ix >= 0].assign(i=ix[ix >= 0]).drop_duplicates("i")
    for c in ("rth_ratio", "close_share", "ah_pct", "ah_price_pct"):
        a = np.full(n, np.nan); a[F.i.to_numpy()] = F[c].to_numpy(float); setattr(bk, c, a)
    srcC = np.zeros(n, bool); srcC[F.i[F.src == "C"].to_numpy()] = True; bk.srcC = srcC
    bk.close_ratio = bk.db_ratio * bk.close_share
    bk.dvol = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    log("frame", n, "session rows joined", len(F))
    return bk


def sub8_ok(bk, guard=True):
    n = bk.n; idx = np.arange(n); days = np.unique(bk.D)
    gap = len(days) - 1 - np.searchsorted(days, bk.D[bk.ends_of - 1]); ended = gap > 10
    recon = np.isin(bk.D, [str(x) for x in russell_recon_days(2003, 2026)])
    ok = (bk.c_px >= 0.5) & (bk.c_px < 8) & (bk.dvol >= 1e6) & np.isfinite(bk.atrp) & (bk.D >= FIRST) & (bk.D <= LAST) & ~recon & \
         ((idx + 61 < bk.ends_of) | (ended & (idx + 1 < bk.ends_of)))
    return ok & ~bk.bad_window if guard else ok


def outcome(bk, pool, S):
    el = np.flatnonzero(pool); r, _ = trail_v2(bk.o, bk.h, bk.l, bk.c, bk.atrp, el.astype(np.int64), bk.ends_of, S)
    R = np.full(bk.n, np.nan); R[el] = r * 100; return R


def excess(bk, R, pool, band):
    m = pool & np.isfinite(R); el = np.flatnonzero(m)
    aq = np.searchsorted(np.quantile(bk.atrp[el], [.2, .4, .6, .8]), bk.atrp[el])
    vq = np.searchsorted(np.quantile(bk.dvol[el], [.2, .4, .6, .8]), bk.dvol[el])
    cm = pd.Series(R[el]).groupby([bk.D[el], band[el], aq, vq]).transform("mean").to_numpy()
    A3 = np.full(bk.n, np.nan); A3[el] = R[el] - cm
    dm = pd.Series(R[el]).groupby(bk.D[el]).transform("mean").to_numpy()
    M = np.full(bk.n, np.nan); M[el] = R[el] - dm
    return A3, M


def arms(bk, pool):
    r, dr, cr = bk.rth_ratio, bk.db_ratio, bk.close_ratio
    base = pool & np.isfinite(r)
    A = {"RTH10": r >= 10, "RTH_5_10": (r >= 5) & (r < 10), "RTH_10_20": (r >= 10) & (r < 20), "RTH_20_50": (r >= 20) & (r < 50),
         "RTH_50_100": (r >= 50) & (r < 100), "RTH_100_up": r >= 100, "ALL10": dr >= 10, "AHDEP10": (dr >= 10) & (cr < 10),
         "RTHCONF10": (dr >= 10) & (cr >= 10), "ORDINARY": r < 2, "ALL10_AH90": (dr >= 10) & (bk.ah_pct >= 0.9), "POOL": np.ones(bk.n, bool)}
    return base, {k: base & v for k, v in A.items()}


def stats(bk, m, R, A3, M, A2=None):
    i = np.flatnonzero(m & np.isfinite(A3))
    if len(i) == 0: return {"n": 0}
    o = {"n": int(len(i)), "days": int(len(np.unique(bk.D[i]))), "tickers": int(len(np.unique(bk.tk[i]))),
         "raw_mean": round(float(R[i].mean()), 3), "raw_median": round(float(np.median(R[i])), 3), "up": round(float((R[i] > 0).mean() * 100), 1),
         "A3": round(float(A3[i].mean()), 3), "A3_median": round(float(np.median(A3[i])), 3), "M": round(float(M[i].mean()), 3)}
    if A2 is not None: o["A2"] = round(float(np.nanmean(A2[i])), 3)
    return o


def run(name, H, bk, pool, R, band, A2=None, extra=None):
    SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; T = SPEC.get("tests") or json.load(open(f"{RO}/rth_vol10_v1/spec.json"))["tests"]
    A3, M = excess(bk, R, pool, band); base, AR = arms(bk, pool)
    idx = np.arange(bk.n)
    W = {w: bk.in_window(idx, *WIN[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}; W["POOLED"] = W["MINE"] | W["VERIFY"] | W["HOLDOUT"]
    out = {"name": name, "pool_n": int(base.sum()), "tables": {}, "tests": {}}
    for w, wm in W.items():
        out["tables"][w] = {k: stats(bk, v & wm, R, A3, M, A2) for k, v in AR.items()}
    yrs = bk.D.astype("U4")
    for h in ("H1", "H2"):
        arm, side = T[h]["arm"], T[h]["side"]; m = AR[arm] & W["POOLED"] & np.isfinite(A3); i = np.flatnonzero(m)
        mine = out["tables"]["MINE"][arm]; ver = out["tables"]["VERIFY"][arm]; hold = out["tables"]["HOLDOUT"][arm]
        stop = not (mine.get("n", 0) and side * mine["A3"] >= 0.10)
        v = verdict_v3(R[i], A3[i], bk.D[i], bk.tk[i], T["alpha"], side=side)
        conds = {"first_test": not stop, "pooled_v3": v["verdict"].startswith("SUPPORTED"), "n>=80": len(i) >= 80,
                 "verify_sign": bool(ver.get("n", 0) and side * ver["A3"] > 0),
                 "holdout_sign": (side * hold["A3"] > 0) if hold.get("n", 0) >= 80 else "reported only (n<80)"}
        if h == "H1":
            p = out["tables"]["POOLED"]
            conds["plateau"] = all(p[b].get("n", 0) >= 80 and side * p[b]["A3"] > 0 for b in ("RTH_10_20", "RTH_20_50"))
        sup = all(c is True or isinstance(c, str) for c in conds.values())
        verdict = "STOP" if stop else ("SUPPORTED" if sup else ("WEAK" if v["verdict"].startswith(("WEAK", "SUPPORTED")) else "NULL"))
        yy = pd.Series(A3[i]).groupby(yrs[i]).agg(["mean", "size"]).round(3)
        out["tests"][h] = {"arm": arm, "side": side, "first_test_MINE_A3": mine.get("A3"), "STOP": stop, "conditions": conds,
                           "pooled": {k: v[k] for k in ("n", "days", "tickers", "raw_mean", "raw_median", "up", "mkt_mean", "block_bound", "day_bound", "years_sign", "max_year_share") if k in v},
                           "years": {y: {"A3": float(r["mean"]), "n": int(r["size"])} for y, r in yy.iterrows()}, "verdict": verdict}
        log(h, arm, "MINE A3", mine.get("A3"), "pooled", v.get("mkt_mean"), "bb", v.get("block_bound"), "→", verdict)
    # descriptive: survivor split, price bands, contrasts
    P = W["POOLED"]
    out["src"] = {s: {k: stats(bk, AR[k] & P & (bk.srcC == (s == "C")), R, A3, M) for k in ("POOL", "RTH10", "AHDEP10")} for s in ("B", "C")}
    out["price_bands"] = {int(b): {k: stats(bk, AR[k] & P & (band == b), R, A3, M) for k in ("RTH10", "AHDEP10", "ALL10")} for b in np.unique(band[base])}
    jr = pd.Series(np.isfinite(bk.rth_ratio)[pool]).groupby(yrs[pool]).mean().round(3).to_dict(); out["join_rate_by_year"] = jr
    if extra: out.update(extra(bk, pool, AR, W, A3))
    return out


def table_md(out):
    L = ["| window | arm | n | days | tk | raw mean | median | up % | A3 | M |", "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for w, t in out["tables"].items():
        for k, s in t.items():
            if s.get("n"): L.append(f"| {w} | {k} | {s['n']} | {s['days']} | {s['tickers']} | {s['raw_mean']:+.2f} | {s['raw_median']:+.2f} | {s['up']} | {s['A3']:+.2f} | {s['M']:+.2f} |")
    return "\n".join(L)
