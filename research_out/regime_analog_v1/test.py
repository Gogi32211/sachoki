"""REGIME_ANALOG_V1 — the sealed test. usage: backend/.venv/bin/python research_out/regime_analog_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, H)
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound                                   # noqa: E402
from analogs import analogs, episodes                                              # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; K = 6; ALPHA = 0.05 / K
for p, h in (("data/regime.parquet", "020239a9c68eaaab"), ("../edge_hist_v1/fires.parquet", "0c7f00d490a91e9c"), ("../hb15_hist_v1/data/events.parquet", "27d023e666262962")):
    assert hashlib.sha256(open(f"{H}/{p}", "rb").read()).hexdigest()[:16] == h, p
R = pd.read_parquet(f"{H}/data/regime.parquet")
S, Z, dist, A, cut = analogs(R, "2026-10-28")
HD = S.index[S.index <= "2021-12-31"]
EPS = episodes(A, HD)
dh = dist.loc[HD]; FAR = dh[dh >= dh.quantile(0.5)].index
log("analog days", len(A), "episodes", len(EPS), "cut", round(cut, 3))
assert len(A) == 879 and len(EPS) == 24
res = {"seal": SEAL, "analog_days": len(A), "episodes": len(EPS)}
if len(EPS) < 5:
    res["verdict"] = "STOP_ALL"; json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1); sys.exit()

bk = Book21(first="2004-01-02", last="2021-12-31")
n = bk.n; D = bk.D; tk = bk.tk; A2 = bk.A2; idx = np.arange(n)
W = {w: bk.in_window(idx, *WIN[w]) for w in ("MINE", "VERIFY")}
YR = np.array([x[:4] for x in D])
ok = bk.ok & np.isfinite(A2)
DI = pd.Index(HD).get_indexer(D); hasR = DI >= 0
inA = np.zeros(len(HD), bool); inA[pd.Index(HD).get_indexer(A)] = True
inF = np.zeros(len(HD), bool); inF[pd.Index(HD).get_indexer(FAR)] = True
isA = hasR & inA[np.maximum(DI, 0)]; isF = hasR & inF[np.maximum(DI, 0)]
log("frame", n)

F = pd.read_parquet(f"{H}/../edge_hist_v1/fires.parquet"); E = pd.read_parquet(f"{H}/../hb15_hist_v1/data/events.parquet")


def mask_of(series, dates):
    r = bk.rows_of("series", np.asarray(series), np.asarray(dates).astype(str)); m = np.zeros(n, bool); m[r[r >= 0]] = True
    return m, float((r >= 0).mean())


SIG = {}
SIG["S1_HB15"] = mask_of(E.series, E.d)
for key, name in (("S2_G3_GAP", "G3-gap"), ("S3_WASHOUT", "Washout"), ("S4_T1_CAPBOUNCE", "T1-CapBounce"), ("S5_DL1", "D+L1"),
                  ("S6_ATOMIC", "Atomic"), ("CONTROL_COIL", "🧊Coil-Floor")):
    g = F[F.setup == name]; SIG[key] = mask_of(g.ticker, g.d)
del F, E

# placebo masks: ANALOG calendar circularly shifted over the 2004-21 regime days
rng = np.random.default_rng(20261124); HDl = list(HD); nH = len(HDl); Apos = pd.Index(HDl).get_indexer(A)
PL = []
for _ in range(200):
    sh = int(rng.integers(250, nH - 250)); pd_ = np.zeros(nH, bool); pd_[(Apos + sh) % nH] = True
    PL.append(hasR & pd_[np.maximum(DI, 0)])
log("placebos ready")


def mstat(m):
    x = A2[m]
    return {"n": int(m.sum()), "mean": round(float(x.mean()), 3) if m.any() else None, "median": round(float(np.median(x)), 3) if m.any() else None,
            "days": int(len(np.unique(D[m]))), "tickers": int(len(np.unique(tk[m])))}


for key, (m0, jr) in SIG.items():
    m = m0 & ok & hasR
    a = m & isA; f = m & isF
    rec = {"join_rate": round(jr, 4), "ALL": mstat(m), "ANALOG": mstat(a), "FAR": mstat(f),
           "MINE_ANALOG": mstat(a & W["MINE"]), "VERIFY_ANALOG": mstat(a & W["VERIFY"]),
           "MINE_ALL": mstat(m & W["MINE"]), "VERIFY_ALL": mstat(m & W["VERIFY"])}
    am = rec["ANALOG"]["mean"]; ff = rec["FAR"]["mean"]
    rec["ANALOG_minus_FAR"] = round(am - ff, 3) if am is not None and ff is not None else None
    if a.sum() >= 2:
        rec["block_bound"] = round(block_bound(A2[a], D[a], ALPHA, +1), 3); rec["day_bound"] = round(day_bound(A2[a], D[a], ALPHA, +1), 3)
    ep = []
    for (s, e, L) in EPS:
        em = a & (D >= s) & (D <= e)
        if em.sum():
            ep.append({"from": s, "to": e, "n": int(em.sum()), "mean": round(float(A2[em].mean()), 3)})
    rec["episodes"] = ep
    big = [x for x in ep if x["n"] >= 10]; pos = sum(x["mean"] > 0 for x in big)
    rec["episodes_pos"] = f"{pos}/{len(big)}"
    rec["by_year_analog"] = {y: mstat(a & (YR == y)) for y in sorted(set(YR[a]))}
    rec["bands_analog"] = {b: mstat(a & (bk.band == k)) for k, b in enumerate(("<21", "21-89", ">=89"))}
    pm = [float(A2[m & p].mean()) for p in PL if (m & p).any()]
    rec["placebo"] = {"p50": round(float(np.median(pm)), 3), "p95": round(float(np.percentile(pm, 95)), 3),
                      "pct_of_analog": round(float((np.array(pm) < (am if am is not None else -99)).mean()), 3)} if pm else {}
    if key != "CONTROL_COIL":
        mA = rec["MINE_ANALOG"]; stop = mA["n"] < 30 or mA["mean"] is None or mA["mean"] < 0.25
        sup = (am is not None and am >= 0.5 and rec.get("block_bound", -1) > 0 and (rec["MINE_ANALOG"]["mean"] or 0) > 0
               and (rec["VERIFY_ANALOG"]["mean"] or 0) > 0 and big and pos / len(big) >= 0.6 and rec["ANALOG"]["days"] >= 150
               and rec["ANALOG"]["tickers"] >= 100)
        weak = am is not None and am >= 0.3 and rec.get("day_bound", -1) > 0
        v = "STOP" if stop else ("SUPPORTED" if sup else "WEAK" if weak else "NULL")
        rec["first_test"] = {"MINE_ANALOG_mean": mA["mean"], "n": mA["n"], "STOP": bool(stop)}
        rec["verdict"] = v
        rec["label"] = ("REGIME_SPECIFIC" if rec["placebo"] and am is not None and am > rec["placebo"]["p95"] else "GENERAL") if v in ("SUPPORTED", "WEAK") else None
    res[key] = rec
    log(key, {k_: rec[k_] for k_ in ("join_rate", "ALL", "ANALOG", "FAR", "MINE_ANALOG", "VERIFY_ANALOG")}, rec.get("block_bound"),
        rec["episodes_pos"], rec["placebo"], rec.get("verdict"), rec.get("label"))
res["k_pass"] = sum(res[k_].get("verdict") == "SUPPORTED" for k_ in SIG if k_ != "CONTROL_COIL")
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done", {k_: res[k_].get("verdict") for k_ in SIG}, "k_pass", res["k_pass"])
