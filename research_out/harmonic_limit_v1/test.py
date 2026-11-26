"""HARMONIC_LIMIT_V1 — sealed test. usage: nice -n 15 backend/.venv/bin/python research_out/harmonic_limit_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, numba  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; tk = bk.tk; D_ = bk.D
P = pd.read_parquet(f"{H}/data/plans.parquet").sort_values("row_t0").reset_index(drop=True)
ends = np.r_[np.flatnonzero(tk[1:] != tk[:-1]) + 1, n]; chain_end = ends[np.searchsorted(ends, P.row_t0.to_numpy(), side="right")]
# next plan on the same chain (cancels an older unfilled one after its t0 bar)
P["nxt"] = P.groupby("ticker").row_t0.shift(-1).fillna(1e18).astype(np.int64)
COST, SLIP = 0.001, 0.001


@numba.njit(cache=True)
def sim(o, h, l, c, t0, nxt, cend, Cp, Dp, st, T1, T2):
    m = len(t0); fr = np.full(m, -1, np.int64); xr = np.full(m, -1, np.int64); R = np.full(m, np.nan); pct = np.full(m, np.nan)
    how = np.zeros(m, np.int8)     # 0 none, 1 stop, 2 T1+T2, 3 T1 then stop, 4 time, 5 T1 then time
    for i in range(m):
        last = min(t0[i] + 30, nxt[i], cend[i] - 1); f = -1
        for t in range(t0[i] + 1, last + 1):
            if l[t] <= Dp[i]:
                f = t; break
            if h[t] > Cp[i]:
                break
        if f < 0:
            continue
        fill = min(Dp[i], o[f]); risk = fill - st[i]
        if risk <= 0:
            continue
        fr[i] = f; ex = np.empty(2); done = np.zeros(2, np.bool_); stopped = False
        if l[f] <= st[i]:
            ex[0] = min(o[f], st[i]) if o[f] <= st[i] else st[i]; ex[1] = ex[0]; done[:] = True; stopped = True; xr[i] = f
        t = f + 1
        while not (done[0] and done[1]):
            if t >= cend[i] or t > f + 20:
                tt = min(t - 1, cend[i] - 1)
                for k in range(2):
                    if not done[k]:
                        ex[k] = c[tt]; done[k] = True
                xr[i] = tt; break
            if l[t] <= st[i]:
                px = min(o[t], st[i])
                for k in range(2):
                    if not done[k]:
                        ex[k] = px; done[k] = True
                stopped = True; xr[i] = t; break
            if not done[0] and h[t] >= T1[i]:
                ex[0] = max(o[t], T1[i]); done[0] = True
            if not done[1] and h[t] >= T2[i]:
                ex[1] = max(o[t], T2[i]); done[1] = True
            if done[0] and done[1]:
                xr[i] = t
            elif t == f + 20:
                for k in range(2):
                    if not done[k]:
                        ex[k] = c[t]; done[k] = True
                xr[i] = t
            t += 1
        cost = COST * fill + (SLIP * fill if stopped else 0.0)
        R[i] = ((ex[0] - fill) + (ex[1] - fill)) / 2.0 / risk - cost / risk
        pct[i] = (((ex[0] + ex[1]) / 2.0) / fill - 1.0 - cost / fill) * 100
        how[i] = 1 if stopped and ex[0] <= fill else (3 if stopped else 2)
    return fr, xr, R, pct, how


fr, xr, R, pct, how = sim(bk.o.astype(np.float64), bk.h.astype(np.float64), bk.l.astype(np.float64), bk.c.astype(np.float64),
                          P.row_t0.to_numpy(), P.nxt.to_numpy(), chain_end, P.C.to_numpy(), P.D.to_numpy(), P.stop.to_numpy(), P.T1.to_numpy(), P.T2.to_numpy())
P["fill"] = fr; P["exit"] = xr; P["R"] = R; P["pct"] = pct; P["how"] = how
F = P[(P.fill >= 0) & np.isfinite(P.R)].copy(); fi = F.fill.to_numpy()
F = F[bk.liq[fi] & ~bk.bad_window[fi]].copy(); fi = F.fill.to_numpy(); F["d"] = D_[fi]; F["dx"] = D_[F.exit.to_numpy()]; F["band"] = bk.band[fi]
log("plans", len(P), "filled", int((P.fill >= 0).sum()), "eligible trades", len(F), F.groupby("harmonic").size().to_dict())
inw = {w: ((F.d >= a) & (F.dx <= b)).to_numpy() for w, (a, b) in WIN.items()}; DES = inw["MINE"] | inw["VERIFY"]
hm = F.harmonic.to_numpy(); Rv = F.R.to_numpy(); dv = F.d.to_numpy(); tv = F.ticker.to_numpy()


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def st(m):
    if m.sum() < 20:
        return {"n": int(m.sum())}
    x = Rv[m]; dm = pd.Series(x).groupby(dv[m]).mean()
    return {"n": int(m.sum()), "days": int(len(dm)), "tickers": int(len(np.unique(tv[m]))), "R": r3(x.mean()), "R_daymean": r3(dm.mean()), "R_median": r3(np.median(x)),
            "win": r3((x > 0).mean() * 100), "pct": r3(F.pct.to_numpy()[m].mean()), "pct_median": r3(np.median(F.pct.to_numpy()[m]))}


def jdiff(ma, mb, alpha, iid=False, mb_=20, nb=5000, seed=20261124):
    days = np.unique(np.r_[dv[ma], dv[mb]]); ia = np.searchsorted(days, dv[ma]); ib = np.searchsorted(days, dv[mb]); nd = len(days)
    sa = np.bincount(ia, Rv[ma], nd); wa = np.bincount(ia, minlength=nd).astype(float); sb = np.bincount(ib, Rv[mb], nd); wb = np.bincount(ib, minlength=nd).astype(float)
    rng = np.random.default_rng(seed); out = np.empty(nb)
    for b in range(nb):
        if iid:
            idx = rng.integers(0, nd, nd)
        else:
            idx = np.empty(nd, np.int64); i = 0
            while i < nd:
                s0 = rng.integers(nd); L = rng.geometric(1 / mb_); k = min(L, nd - i); idx[i:i + k] = (s0 + np.arange(k)) % nd; i += k
        out[b] = sa[idx].sum() / max(wa[idx].sum(), 1) - sb[idx].sum() / max(wb[idx].sum(), 1)
    return float(np.percentile(out, 100 * alpha))


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
T = {w: st(hm & inw[w]) for w in WIN}; m = hm & DES; P1 = st(m)
P1["block_bound"] = r3(block_bound(Rv[m], dv[m], ALPHA)); P1["day_bound"] = r3(day_bound(Rv[m], dv[m], ALPHA))
yr = pd.Series(Rv[m]).groupby(dv[m].astype("U4")).mean(); P1["years_pos"] = f"{int((yr > 0).sum())}/{len(yr)}"; P1["years"] = yr.round(3).to_dict()
T["pooled_2004_21"] = P1; mi = T["MINE"].get("R"); T["first_test"] = {"MINE_R": mi, "STOP": bool(mi is None or mi < FT)}
halves = all((T[w].get("R") or -9) > 0 for w in ("MINE", "VERIFY")); size = P1["days"] >= 200 and P1["tickers"] >= 100
T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if P1["R"] >= 0.10 and P1["block_bound"] > 0 and halves and size
                else "WEAK" if P1["R"] >= 0.05 and P1["day_bound"] > 0 else "NULL")
res["tests"]["H1"] = T; log("H1", T["verdict"], {w: T[w].get("R") for w in WIN}, {k: P1[k] for k in ("n", "days", "R", "R_median", "win", "pct", "block_bound", "years_pos")})
T = {}
for w in WIN:
    a, b = hm & inw[w], ~hm & inw[w]; T[w] = {"A": st(a), "B": st(b), "delta": r3(Rv[a].mean() - Rv[b].mean()) if a.sum() >= 20 and b.sum() >= 20 else None}
a, b = hm & DES, ~hm & DES; dl = float(Rv[a].mean() - Rv[b].mean())
T["pooled_2004_21"] = {"delta": r3(dl), "block_bound": r3(jdiff(a, b, ALPHA)), "day_bound": r3(jdiff(a, b, ALPHA, iid=True))}
mi = T["MINE"]["delta"]; T["first_test"] = {"MINE_delta": mi, "STOP": bool(mi is None or mi < FT)}
halves = all((T[w]["delta"] or -9) > 0 for w in ("MINE", "VERIFY")) and all((T[w]["A"].get("R") or -9) > 0 for w in ("MINE", "VERIFY"))
Pp = T["pooled_2004_21"]
T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if dl >= 0.10 and Pp["block_bound"] > 0 and halves and P1["days"] >= 200
                else "WEAK" if dl >= 0.05 and Pp["day_bound"] > 0 else "NULL")
res["tests"]["H2"] = T; log("H2", T["verdict"], {w: T[w]["delta"] for w in WIN}, Pp, "control", {w: T[w]["B"].get("R") for w in WIN})
d = res["descriptive"]
d["by_pattern"] = {k: {"harmonic": st(hm & DES & (F.kind == k).to_numpy()), "control": st(~hm & DES & (F.kind == k).to_numpy()),
                       "HOLDOUT": st(hm & inw["HOLDOUT"] & (F.kind == k).to_numpy())} for k in ("Gartley", "Butterfly", "Bat", "Crab")}
d["fill_rate"] = {str(h_): r3(((P.fill >= 0) & (P.harmonic == h_)).sum() / max((P.harmonic == h_).sum(), 1) * 100) for h_ in (True, False)}
d["exit_mix_harmonic"] = F[hm & DES].how.value_counts(normalize=True).round(3).to_dict()
d["bands"] = {bn: st(hm & DES & (F.band.to_numpy() == i)) for i, bn in enumerate(("<21", "21-89", ">=89"))}
d["HOLDOUT"] = {"harmonic": st(hm & inw["HOLDOUT"]), "control": st(~hm & inw["HOLDOUT"])}
log("by pattern", {k: (v["harmonic"].get("R"), v["control"].get("R"), v["harmonic"].get("win"), v["HOLDOUT"].get("R")) for k, v in d["by_pattern"].items()})
log("fill rate %", d["fill_rate"], "exit mix (1 stop-loss, 3 stop after T1 / stop above fill, 2 targets/time)", d["exit_mix_harmonic"])
log("bands", {k: v.get("R") for k, v in d["bands"].items()}, "HOLDOUT", {k: v.get("R") for k, v in d["HOLDOUT"].items()})
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h_: t["verdict"] for h_, t in res["tests"].items()})
