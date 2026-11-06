"""HLRS_HIST_V1 — the sealed test. Needs data/hl_A.parquet (features.py, no outcomes) and CONTRACT.json = PASS.
usage: backend/.venv/bin/python research_out/hlrs_hist_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
assert json.load(open(f"{H}/CONTRACT.json"))["pass"], "data contract FAIL -> STOPPED"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/autoresearch")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v2                                            # noqa: E402
from harness import _measure                                                   # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 2; YEARS = range(2004, 2022)
bk = Book21(first="2004-01-02", last="2021-09-30"); n = bk.n; idx = np.arange(n); tk = bk.tk
ok = bk.ok & np.isfinite(bk.A2)
HL = pd.read_parquet(f"{H}/data/hl_A.parquet")
def mask(df):
    ix = bk.rows_of("series", df.series.to_numpy(), df.d.to_numpy()); m = np.zeros(n, bool); m[ix[ix >= 0]] = True; return m, int((ix >= 0).sum())
hl10, on10 = mask(HL[HL.hl & (HL.pct >= 10)]); hlsm, _ = mask(HL[HL.hl & (HL.pct < 10)]); ll, _ = mask(HL[~HL.hl])
def lagged(m, a, b):                                                           # m fired on any of t-b .. t-a, same chain
    out = np.zeros(n, bool)
    for L in range(a, b + 1):
        if L == 0:
            out |= m; continue
        s = np.zeros(n, bool); s[L:] = m[:-L] & (tk[L:] == tk[:-L]); out |= s
    return out
log("HL10 rows", int(hl10.sum()), "on frame", on10, "eligible", int((hl10 & ok).sum()))
ARMS = {"H1_HL10_LAG": (lagged(hl10, 12, 14), +1), "H2_HL10_TODAY": (hl10, -1)}
res = {"seal": SEAL, "contract": json.load(open(f"{H}/CONTRACT.json")), "tests": {}}
for name, (m, side) in ARMS.items():
    arm, base = m & ok, ok & ~m
    r = {"MINE": _measure(bk, arm, base, side, WIN["MINE"], YEARS), "VERIFY": _measure(bk, arm, base, side, WIN["VERIFY"], YEARS)}
    md = r["MINE"]["delta"]; stop = md is None or (side * md < 0.25)
    pooled = arm & (bk.in_window(idx, *WIN["MINE"]) | bk.in_window(idx, *WIN["VERIFY"]))
    v = verdict_v2(bk.A2[pooled], bk.D[pooled], tk[pooled], ALPHA, mine_sign=np.sign(md or 0), side=side)
    both = side * (md or 0) > 0 and side * (r["VERIFY"]["delta"] or 0) > 0
    r["first_test"] = {"mine_delta": md, "stop": stop}; r["pooled"] = v
    r["verdict"] = "STOP" if stop else (v["verdict"] if (v["verdict"] != "SUPPORTED" or both) else "WEAK")
    res["tests"][name] = r
    log(name, "MINE", md, r["MINE"].get("p_block"), r["MINE"].get("years_sign"), "| VERIFY", r["VERIFY"]["delta"], r["VERIFY"].get("p_block"),
        r["VERIFY"].get("years_sign"), "| pooled", v["mean"], v["block_bound"], v["years_sign"], "->", r["verdict"])
D = {"lag_profile": {}}
for L in list(range(0, 21)) + [25, 30]:
    m = lagged(hl10, L, L) & ok
    D["lag_profile"][L] = {w: (_measure(bk, m, ok & ~m, +1, WIN[w], YEARS) or {}).get("delta") for w in ("MINE", "VERIFY")}
log("lag profile", D["lag_profile"])
for nm, m in (("HL_lt10_lag12_14", lagged(hlsm, 12, 14)), ("HL_lt10_today", hlsm), ("LL_today", ll), ("LL_lag12_14", lagged(ll, 12, 14))):
    D[nm] = {w: _measure(bk, m & ok, ok & ~m, +1, WIN[w], YEARS) for w in ("MINE", "VERIFY")}
    log(nm, {w: (D[nm][w].get("delta"), D[nm][w].get("years_sign"), D[nm][w].get("n")) for w in D[nm]})
D["events_by_year"] = pd.Series(bk.D[hl10 & ok].astype("U4")).value_counts().sort_index().to_dict()
res["descriptive"] = D
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("DONE", {k: v["verdict"] for k, v in res["tests"].items()})
