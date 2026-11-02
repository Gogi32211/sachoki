"""SHELF_BREAK_V1 — the sealed test (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/shelf_break_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, H)
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v2                                              # noqa: E402
import detect as DT                                                               # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 3
bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; D = bk.D; tk = bk.tk; A2 = bk.A2; R2 = bk.R2
v = bk.B["volume"].to_numpy(float); av = bk.B["avg_vol_20d"].to_numpy(float)
log("frame", n, "eligible", int(bk.ok.sum()))
F = {k: np.zeros(n, bool) for k in ("a", "b", "c", "a0", "b0", "c0")}; touch = np.full(n, np.nan); shelf = np.full(n, np.nan); hvn = np.full(n, np.nan)
starts = np.r_[bk.starts, n]
for s, e in zip(starts[:-1], starts[1:]):
    if e - s < DT.W + 10:
        continue
    o = DT.run(bk.h[s:e], bk.l[s:e], bk.c[s:e], v[s:e], av[s:e], bk.atrp[s:e])
    for k in F:
        F[k][s:e] = o[k]
    touch[s:e] = o["touch"]; shelf[s:e] = o["shelf"]; hvn[s:e] = o["hv"]
log("detected", {k: int(x.sum()) for k, x in F.items()})
ax = np.flatnonzero(bk.B["sym"].to_numpy() == "AXTI"); ax = ax[D[ax] >= "2025-06-01"]
log("AXTI parity (expect a 07-08/09/17 08-20, b 08-22, c 08-25):", {k: [D[i] for i in ax if F[k][i]] for k in ("a", "b", "c")})

idx = np.arange(n); el = bk.ok & np.isfinite(A2)
W = {w: bk.in_window(idx, *WIN[w if w != "HOLDOUT" else "HOLDOUT_descriptive"]) for w in ("MINE", "VERIFY", "HOLDOUT")}
MV = W["MINE"] | W["VERIFY"]


def stats(m):
    x = A2[m]; r = R2[m]
    if len(x) == 0:
        return {"n": 0}
    return {"n": int(len(x)), "days": int(len(np.unique(D[m]))), "tickers": int(len(np.unique(tk[m]))), "mean": round(float(x.mean()), 3),
            "median": round(float(np.median(x)), 3), "win_R2": round(float((r > 0).mean()), 3), "tail_R2_50": round(float((r >= 50).mean()), 4)}


res = {"spec": f"seal {SEAL}", "detected": {k: int(x.sum()) for k, x in F.items()}, "tests": {}, "descriptive": {}}
for arm, key in (("H_A_ATTACK", "a"), ("H_B_BREAK", "b"), ("H_C_RETEST", "c")):
    ev = F[key] & el
    mine = stats(ev & W["MINE"]); ver = stats(ev & W["VERIFY"]); hold = stats(ev & W["HOLDOUT"])
    stop = mine.get("n", 0) == 0 or mine["mean"] < 0.25
    m = ev & MV
    rec = {"first_test_MINE": mine.get("mean"), "STOP": bool(stop), "MINE": mine, "VERIFY": ver, "HOLDOUT_descriptive": hold}
    if m.sum() >= 30:
        vv = verdict_v2(A2[m], D[m], tk[m], ALPHA, mine_sign=mine.get("mean", 0) or 0, side=+1)
        rec.update({"pooled": vv, "verdict": "NULL" if stop else vv["verdict"]})
        yy = pd.Series(A2[m]).groupby(pd.Series(D[m]).str[:4]).mean().round(2)
        rec["yearly"] = yy.to_dict()
    else:
        rec["verdict"] = "NULL"
    # descriptive controls
    c0 = F[key + "0"] & el
    rec["control_volume_gate_off"] = {"MINE": stats(c0 & W["MINE"]), "VERIFY": stats(c0 & W["VERIFY"]), "pooled": stats(c0 & MV)}
    rec["bands"] = {b: stats(m & (bk.band == i)) for i, b in enumerate(("$8-21", "$21-89", ">=$89"))}
    res["tests"][arm] = rec
    log(arm, "MINE", mine, "VERIFY", ver, "→", rec["verdict"])
a = F["a"] & el & MV
res["descriptive"]["attack_touch_bins"] = {b: stats(a & (touch >= lo) & (touch < hi)) for b, lo, hi in (("5-9", 5, 10), ("10-19", 10, 20), ("20+", 20, 1e9))}
q = np.nanquantile(shelf[a], [1 / 3, 2 / 3]) if a.sum() else [np.nan, np.nan]
res["descriptive"]["attack_shelf_terciles"] = {"cuts": [round(float(x), 3) for x in q], "low": stats(a & (shelf < q[0])), "mid": stats(a & (shelf >= q[0]) & (shelf < q[1])), "high": stats(a & (shelf >= q[1]))}
res["descriptive"]["attack_hv_bins"] = {b: stats(a & (hvn >= lo) & (hvn < hi)) for b, lo, hi in (("2", 2, 3), ("3-4", 3, 5), ("5+", 5, 1e9))}
fa = np.zeros(n, bool); lastp = -10**9; prev = None
for i in np.flatnonzero(F["a"]):
    if tk[i] != prev:
        prev, lastp = tk[i], -10**9
    if i - lastp > 120:
        fa[i] = True
    lastp = i
res["descriptive"]["first_attack_per_ceiling"] = stats(fa & el & MV)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
log("descriptive", json.dumps(res["descriptive"], default=str)[:1500])
log("done")
