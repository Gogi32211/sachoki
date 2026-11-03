"""SPIKE_RETEST_V1 — the sealed test (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/spike_retest_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert len(sys.argv) > 1 and SEAL == sys.argv[1], SEAL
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
EV = {}; AB = np.zeros(n, bool); mult = np.full(n, np.nan); depth = np.full(n, np.nan); under = np.zeros(n, bool); runp = np.full(n, np.nan)
SPK = (av > 0) & (v >= DT.VOL_X * av) & (bk.h > bk.l)
starts = np.r_[bk.starts, n]
for body in (False, True):
    e_ = np.zeros(n, bool)
    for s, e in zip(starts[:-1], starts[1:]):
        if e - s < 30:
            continue
        o = DT.run(bk.o[s:e], bk.h[s:e], bk.l[s:e], bk.c[s:e], v[s:e], av[s:e], body)
        e_[s:e] = o["ev"]
        if not body:
            AB[s:e] = o["ab"]; mult[s:e] = o["mult"]; depth[s:e] = o["depth"]; under[s:e] = o["under"]; runp[s:e] = o["run"]
    EV["body" if body else "range"] = e_
log("detected", {k: int(x.sum()) for k, x in EV.items()}, "ABOVE", int(AB.sum()), "spikes", int(SPK.sum()))

idx = np.arange(n); el = bk.ok & np.isfinite(A2)
W = {w: bk.in_window(idx, *WIN[w if w != "HOLDOUT" else "HOLDOUT_descriptive"]) for w in ("MINE", "VERIFY", "HOLDOUT")}
MV = W["MINE"] | W["VERIFY"]


def stats(m, x=None):
    x = A2[m] if x is None else x[m]; r = R2[m]; ok = np.isfinite(x); x = x[ok]; r = r[ok]
    if len(x) == 0:
        return {"n": 0}
    dd = D[m][ok]
    return {"n": int(len(x)), "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(tk[m][ok]))), "mean": round(float(x.mean()), 3),
            "median": round(float(np.median(x)), 3), "win_R2": round(float((r > 0).mean()), 3), "tail_R2_50": round(float((r >= 50).mean()), 4)}


# H3: A2 minus the ABOVE mean of the same month x price band (cells with >= 20 ABOVE events)
mon = pd.Series(D).str[:7].to_numpy()
abm = el & AB
cell = pd.DataFrame({"m": mon[abm], "b": bk.band[abm], "a": A2[abm]}).groupby(["m", "b"]).a.agg(["mean", "size"])
cell = cell[cell["size"] >= 20]["mean"]
cm = cell.reindex(pd.MultiIndex.from_arrays([mon, bk.band])).to_numpy()
X3 = np.where(EV["range"] & el, A2 - cm, np.nan)

res = {"spec": f"seal {SEAL}", "detected": {k: int(x.sum()) for k, x in EV.items()}, "above": int(AB.sum()), "tests": {}, "descriptive": {}}
for arm, mask, x in (("H1_RETEST_RANGE", EV["range"], A2), ("H2_RETEST_BODY", EV["body"], A2), ("H3_RETEST_MINUS_ABOVE", EV["range"], X3)):
    ev = mask & el & np.isfinite(x)
    mine = stats(ev & W["MINE"], x); ver = stats(ev & W["VERIFY"], x); hold = stats(ev & W["HOLDOUT"], x)
    stop = mine.get("n", 0) == 0 or mine["mean"] < 0.25
    m = ev & MV
    rec = {"first_test_MINE": mine.get("mean"), "STOP": bool(stop), "MINE": mine, "VERIFY": ver, "HOLDOUT_descriptive": hold}
    if m.sum() >= 30:
        vv = verdict_v2(x[m], D[m], tk[m], ALPHA, mine_sign=mine.get("mean", 0) or 0, side=+1)
        rec.update({"pooled": vv, "verdict": "NULL" if stop else vv["verdict"]})
        rec["yearly"] = pd.Series(x[m]).groupby(pd.Series(D[m]).str[:4]).mean().round(2).to_dict()
    else:
        rec["verdict"] = "NULL"
    rec["bands"] = {b: stats(m & (bk.band == i), x) for i, b in enumerate(("$8-21", "$21-89", ">=$89"))}
    res["tests"][arm] = rec
    log(arm, "MINE", mine, "VERIFY", ver, "HOLDOUT", hold, "→", rec["verdict"], rec.get("pooled"))

r1 = EV["range"] & el
d = res["descriptive"]
for w in ("MINE", "VERIFY", "HOLDOUT"):
    d[f"spike_alone_{w}"] = stats(SPK & el & W[w]); d[f"above_{w}"] = stats(AB & el & W[w])
d["undercut"] = {"yes": stats(r1 & MV & under), "no": stats(r1 & MV & ~under)}
d["depth"] = {b: stats(r1 & MV & (depth >= lo) & (depth < hi)) for b, lo, hi in (("0-33%", 0, 1 / 3), ("33-67%", 1 / 3, 2 / 3), ("67%+", 2 / 3, 99))}
d["run"] = {b: stats(r1 & MV & (runp >= lo) & (runp < hi)) for b, lo, hi in (("2-5%", .02, .05), ("5-10%", .05, .10), ("10%+", .10, 99))}
d["spike_mult"] = {b: stats(r1 & MV & (mult >= lo) & (mult < hi)) for b, lo, hi in (("3-5", 3, 5), ("5-10", 5, 10), ("10+", 10, 1e9))}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
log("descriptive", json.dumps(d, default=str))
log("done")
