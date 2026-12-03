"""BASE_RETEST_HIST_V1 — sealed test. usage (repo root):
    taskpolicy -t 2 -l 2 backend/.venv/bin/python research_out/base_retest_hist_v1/test.py <seal16> > research_out/base_retest_hist_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v3, day_demean
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]
t0 = time.time()
def log(*a): print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)

EVP = f"{RO}/base_retest_v1/data/events.parquet"
sha = hashlib.sha256(open(EVP, "rb").read()).hexdigest()[:16]
assert sha == "5771777102955c4e", f"events changed: {sha}"
E = pd.read_parquet(EVP)
bk = Book21(first="2003-06-02", last=WIN["HOLDOUT"][1])
r = E.row.to_numpy()
assert (bk.tk[r] == E.ticker.to_numpy()).all() and (bk.D[r].astype(str) == E.d.to_numpy()).all(), "frame rows differ"
M2 = bk.market_excess(); E["R2"] = bk.R2[r]; E["M2"] = M2[r]; E["A2"] = bk.A2[r]; E["ok"] = bk.ok[r]
# EMA200 turn (the atlas function, frozen in base_retest_v1/atlas.py)
src = open(f"{RO}/base_retest_v1/atlas.py").read()
ns = {}; exec("import numpy as np\nfrom numba import njit\n" + src[src.index("@njit(cache=False)"):src.index("_c = bk.B.close")], ns)
ang, run = ns["_ema_turn"](bk.B.close.to_numpy(float), bk.B.atr_14.to_numpy(float), np.r_[True, bk.tk[1:] != bk.tk[:-1]], 200, 10)
E["turn200"] = run[r]
E = E[E.L1000 & ~E.seam & ~E.right_edge & E.ok & np.isfinite(E.R2) & np.isfinite(E.M2)].copy()
inner = E.type.str.startswith("I")
E = E[(inner & (E.fam_seq == 0)) | (~inner & (E.fam_seq == 1))].copy()
E["lv"] = E.level.round(4)
E = E.sort_values("scale").drop_duplicates(["ticker", "d", "type", "lv"], keep="first")
E["band"] = np.where(E.close >= 89, "≥89", np.where(E.close >= 21, "21-89", "<21"))
for w, (lo, hi) in WIN.items():
    E[w] = bk.in_window(E.row.to_numpy(), lo, hi)
log("events after universe", len(E), E.type.value_counts().to_dict())
# CONSO from the lake on the retest bar
from analytics.engine import Store
from analytics import paths
st = Store.get(); LB = pd.read_parquet(paths.BARS, columns=["ticker", "d"]); LB["d"] = LB.d.astype(str)
pos = pd.Series(np.arange(len(LB)), index=pd.MultiIndex.from_arrays([LB.ticker.astype(str).to_numpy(), LB.d.to_numpy()])); pos = pos[~pos.index.duplicated()]
R = E[E.type.isin(["O_RETEST1", "O_RETEST2"])].copy()
lr = pos.reindex(pd.MultiIndex.from_arrays([R.sym.astype(str).to_numpy(), R.d.to_numpy()])).to_numpy()
match = {w: round(float(np.isfinite(lr[R[w].to_numpy()]).mean()), 4) for w in WIN}
R = R[np.isfinite(lr)].copy(); lr = lr[np.isfinite(lr)].astype(np.int64)
cm = np.zeros(st.N, bool); cm[st.atom_rows("combo_sig:CONSO")] = True; R["conso"] = cm[lr]
R["quality"] = R.conso & (R.close < 89) & (R.turn200 > 0) & (R.ret20 <= 0.095)
R["bad"] = (~R.conso) | (R.close >= 89) | (R.turn200 <= 0)
log("retests (lake-matched)", len(R), "match by window", match)

OUT = {"name": SPEC["name"], "seal": SEAL, "lake_match": match, "windows": {}, "verdicts": {}}


def block(name, x, arm, side, extra=None):
    res = {}
    for w in WIN:
        m = arm & R[w].to_numpy() if extra is None else arm & extra[w]
        res[w] = verdict_v3(R.R2.to_numpy()[m], x[m], R.d.to_numpy()[m], R.ticker.to_numpy()[m], ALPHA, side=side, a2=R.A2.to_numpy()[m])
    return res


q = R.quality.to_numpy(); b = R.bad.to_numpy()
x1 = day_demean(R.M2.to_numpy(), R.d.to_numpy(), ~q); OUT["windows"]["H1"] = block("H1", x1, q, +1)
x2 = day_demean(R.M2.to_numpy(), R.d.to_numpy(), ~b); OUT["windows"]["H2"] = block("H2", x2, b, -1)
# H3 — same family: retest 1 (not after a reclaim) vs its break
br = E[E.type == "OUTER_BREAK"].set_index(["ticker", "scale", "fam"])
rt = E[(E.type == "O_RETEST1") & ~E.after_rec].set_index(["ticker", "scale", "fam"])
both = br.index.intersection(rt.index)
br = br.loc[both]; rt = rt.loc[both]
P3 = pd.DataFrame({"d": rt.d.to_numpy(), "ticker": rt.reset_index().ticker.to_numpy(), "x": rt.M2.to_numpy() - br.M2.to_numpy(),
                   "R2": rt.R2.to_numpy() - br.R2.to_numpy(), "A2": rt.A2.to_numpy() - br.A2.to_numpy(), "brk_M2": br.M2.to_numpy(), "rt_M2": rt.M2.to_numpy()})
for w in WIN:
    P3[w] = rt[w].to_numpy()
OUT["windows"]["H3"] = {w: verdict_v3(P3.R2[P3[w]], P3.x[P3[w]], P3.d[P3[w]], P3.ticker[P3[w]], ALPHA, side=+1, a2=P3.A2[P3[w]]) for w in WIN}
for w in WIN:
    OUT["windows"]["H3"][w]["break_M2"] = round(float(P3.brk_M2[P3[w]].mean()), 3) if P3[w].any() else None
    OUT["windows"]["H3"][w]["retest_M2"] = round(float(P3.rt_M2[P3[w]].mean()), 3) if P3[w].any() else None
# first test
ft = OUT["windows"]["H1"]["VERIFY"].get("mkt_mean")
OUT["first_test"] = {"H1_VERIFY_mean": ft, "threshold": FT, "stop": bool(ft is None or ft < FT)}
for h in ("H1", "H2", "H3"):
    v = OUT["windows"][h]["VERIFY"]
    OUT["verdicts"][h] = "NULL (STOPPED by the first test)" if OUT["first_test"]["stop"] else v.get("verdict")
# descriptive
D = {}
for w in WIN:
    m = R[w]
    D[w] = {"all_retests_M2": round(float(R.M2[m].mean()), 3), "quality": {"n": int((m & R.quality).sum()), "M2": round(float(R.M2[m & R.quality].mean()), 3),
            "med": round(float(R.M2[m & R.quality].median()), 3), "raw": round(float(R.R2[m & R.quality].mean()), 3)},
            "bad": {"n": int((m & R.bad).sum()), "M2": round(float(R.M2[m & R.bad].mean()), 3), "med": round(float(R.M2[m & R.bad].median()), 3)},
            "neither": {"n": int((m & ~R.bad & ~R.quality).sum()), "M2": round(float(R.M2[m & ~R.bad & ~R.quality].mean()), 3)},
            "quality_bands": {k: round(float(g.M2.mean()), 3) for k, g in R[m & R.quality].groupby("band") if len(g) >= 30},
            "quality_scale": {k: round(float(g.M2.mean()), 3) for k, g in R[m & R.quality].groupby("scale") if len(g) >= 30},
            "quality_L500": round(float(R.M2[m & R.quality & R.L500].mean()), 3) if (m & R.quality & R.L500).sum() >= 30 else None,
            "quality_years": {k: round(float(v), 3) for k, v in R[m & R.quality].groupby(R.d.str[:4]).M2.mean().items()}}
OUT["descriptive"] = D
cal = R[R.sym.isin(["VEEV", "NTAP"]) & (R.d >= "2026-01-01")][["sym", "scale", "d", "type", "level", "conso", "close", "turn200", "ret20", "quality", "bad", "R2", "M2"]]
OUT["calibration"] = cal.astype(str).values.tolist()
OUT["secs"] = round(time.time() - t0)
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("first test", OUT["first_test"]); log("verdicts", OUT["verdicts"])
for h in ("H1", "H2", "H3"):
    for w in WIN:
        v = OUT["windows"][h][w]
        log(h, w, {k: v.get(k) for k in ("n", "days", "tickers", "raw_mean", "raw_median", "mkt_mean", "mkt_median", "a2_mean", "block_bound", "day_bound", "years_sign", "verdict")},
            {k: v.get(k) for k in ("break_M2", "retest_M2") if k in v})
for w in WIN:
    log("descriptive", w, json.dumps(D[w], ensure_ascii=False))
log("calibration", OUT["calibration"])
