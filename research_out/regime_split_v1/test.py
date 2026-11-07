"""REGIME_SPLIT_V1 — the sealed test. usage: backend/.venv/bin/python research_out/regime_split_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, H)
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound                                   # noqa: E402
from segments import segments, episodes                                            # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; K = 12; ALPHA = 0.05 / K
for p, h in (("../regime_analog_v1/data/regime.parquet", "020239a9c68eaaab"), ("../edge_hist_v1/fires.parquet", "0c7f00d490a91e9c"),
             ("../hb15_hist_v1/data/events.parquet", "27d023e666262962")):
    assert hashlib.sha256(open(f"{H}/{p}", "rb").read()).hexdigest()[:16] == h, p
HD, SEG = segments(pd.read_parquet(f"{H}/../regime_analog_v1/data/regime.parquet"))
assert len(SEG["STRESS"]) == 1274 and len(SEG["BROAD"]) == 2239
EPS = {s: episodes(SEG[s], HD) for s in SEG}
log({s: (len(SEG[s]), len(EPS[s])) for s in SEG})

bk = Book21(first="2004-01-02", last="2021-12-31")
n = bk.n; D = bk.D; tk = bk.tk; A2 = bk.A2; idx = np.arange(n)
W = {w: bk.in_window(idx, *WIN[w]) for w in ("MINE", "VERIFY")}
YR = np.array([x[:4] for x in D]); ok = bk.ok & np.isfinite(A2)
HI = pd.Index(HD); DI = HI.get_indexer(D); hasR = DI >= 0; nH = len(HD)
segpos = {s: HI.get_indexer(SEG[s]) for s in SEG}


def daymask(pos):
    m = np.zeros(nH, bool); m[pos] = True
    return hasR & m[np.maximum(DI, 0)]


ISM = {s: daymask(segpos[s]) for s in SEG}
rng = np.random.default_rng(20261124)
PL = {s: [daymask((segpos[s] + int(rng.integers(250, nH - 250))) % nH) for _ in range(200)] for s in SEG}
log("placebos ready")

F = pd.read_parquet(f"{H}/../edge_hist_v1/fires.parquet"); E = pd.read_parquet(f"{H}/../hb15_hist_v1/data/events.parquet")


def mask_of(series, dates):
    r = bk.rows_of("series", np.asarray(series), np.asarray(dates).astype(str)); m = np.zeros(n, bool); m[r[r >= 0]] = True
    return m


SIG = {"S1_HB15": mask_of(E.series, E.d)}
for key, name in (("S2_G3_GAP", "G3-gap"), ("S3_WASHOUT", "Washout"), ("S4_T1_CAPBOUNCE", "T1-CapBounce"), ("S5_DL1", "D+L1"),
                  ("S6_ATOMIC", "Atomic"), ("CONTROL_COIL", "🧊Coil-Floor")):
    g = F[F.setup == name]; SIG[key] = mask_of(g.ticker, g.d)
del F, E


def mstat(m):
    x = A2[m]
    return {"n": int(m.sum()), "mean": round(float(x.mean()), 3) if m.any() else None, "median": round(float(np.median(x)), 3) if m.any() else None,
            "days": int(len(np.unique(D[m]))), "tickers": int(len(np.unique(tk[m])))}


res = {"seal": SEAL, "segments": {s: {"days": len(SEG[s]), "episodes": len(EPS[s])} for s in SEG}}
for key, m0 in SIG.items():
    res[key] = {}
    for s in SEG:
        a = m0 & ok & ISM[s]
        rec = {"SEG": mstat(a), "MINE": mstat(a & W["MINE"]), "VERIFY": mstat(a & W["VERIFY"])}
        am = rec["SEG"]["mean"]
        if a.sum() >= 2:
            rec["block_bound"] = round(block_bound(A2[a], D[a], ALPHA, +1), 3); rec["day_bound"] = round(day_bound(A2[a], D[a], ALPHA, +1), 3)
        ep = []
        for (s0, e0, L) in EPS[s]:
            em = a & (D >= s0) & (D <= e0)
            if em.sum():
                ep.append({"from": s0, "to": e0, "n": int(em.sum()), "mean": round(float(A2[em].mean()), 3)})
        big = [x for x in ep if x["n"] >= 10]; pos = sum(x["mean"] > 0 for x in big)
        rec["episodes"] = ep; rec["episodes_pos"] = f"{pos}/{len(big)}"
        ys = pd.Series(A2[a]).groupby(YR[a]).sum()
        rec["max_year_share"] = round(float(ys.clip(lower=0).max() / max(ys.clip(lower=0).sum(), 1e-9)), 3) if a.any() else None
        rec["by_year"] = {y: mstat(a & (YR == y)) for y in sorted(set(YR[a]))}
        rec["bands"] = {b: mstat(a & (bk.band == k)) for k, b in enumerate(("<21", "21-89", ">=89"))}
        pm = [float(A2[m0 & ok & p].mean()) for p in PL[s] if (m0 & ok & p).any()]
        rec["placebo"] = {"p50": round(float(np.median(pm)), 3), "p95": round(float(np.percentile(pm, 95)), 3),
                          "pct": round(float((np.array(pm) < (am if am is not None else -99)).mean()), 3)} if pm else {}
        if key != "CONTROL_COIL":
            mA = rec["MINE"]; stop = mA["n"] < 30 or mA["mean"] is None or mA["mean"] < 0.25
            sup = (am is not None and am >= 0.5 and rec.get("block_bound", -1) > 0 and (rec["MINE"]["mean"] or 0) > 0 and (rec["VERIFY"]["mean"] or 0) > 0
                   and big and pos / len(big) >= 0.6 and rec["SEG"]["days"] >= 150 and rec["SEG"]["tickers"] >= 100
                   and (s != "STRESS" or (rec["max_year_share"] or 1) <= 0.40))
            weak = am is not None and am >= 0.3 and rec.get("day_bound", -1) > 0
            v = "STOP" if stop else ("SUPPORTED" if sup else "WEAK" if weak else "NULL")
            rec["first_test"] = {"MINE_mean": mA["mean"], "n": mA["n"], "STOP": bool(stop)}
            rec["verdict"] = v
            rec["label"] = ("SEGMENT_SPECIFIC" if rec["placebo"] and am > rec["placebo"]["p95"] else "GENERAL") if v in ("SUPPORTED", "WEAK") else None
        res[key][s] = rec
        log(key, s, {k_: rec[k_] for k_ in ("SEG", "MINE", "VERIFY")}, rec.get("block_bound"), rec["episodes_pos"], rec["max_year_share"],
            rec["placebo"], rec.get("verdict"), rec.get("label"))
res["k_pass"] = sum(res[k_][s].get("verdict") == "SUPPORTED" for k_ in SIG if k_ != "CONTROL_COIL" for s in SEG)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done k_pass", res["k_pass"])
