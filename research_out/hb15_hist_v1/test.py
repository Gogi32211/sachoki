"""HB15_HIST_V1 — the sealed test (spec.json / SPEC.md). Needs data/events.parquet + data/ctx.parquet (features.py, no outcomes)
and CONTRACT.json = PASS. usage: backend/.venv/bin/python research_out/hb15_hist_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
assert json.load(open(f"{H}/CONTRACT.json"))["pass"], "data contract FAIL -> STOPPED"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/autoresearch")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v2                                            # noqa: E402
from harness import _measure                                                   # Δ, block p, years, bands, top-20, trim

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 2
YEARS = range(2004, 2022)
bk = Book21(first="2004-01-02", last="2021-09-30"); n = bk.n; idx = np.arange(n)
log("frame", n, "ok", int(bk.ok.sum()))
ok = bk.ok & np.isfinite(bk.A2); q5 = bk.aq(idx) == 4


def mask(df):
    ix = bk.rows_of("series", df.series.to_numpy(), df.d.to_numpy()); m = np.zeros(n, bool); m[ix[ix >= 0]] = True
    return m, int((ix >= 0).sum())


E = pd.read_parquet(f"{H}/data/events.parquet"); C = pd.read_parquet(f"{H}/data/ctx.parquet")
hb, on = mask(E); ctx, on_c = mask(C)
log("events", len(E), "on frame", on, "eligible", int((hb & ok).sum()), "| ctx rows", len(C), "on frame", on_c)
ARMS = {"H1_HB15": (hb & ok, ok & ~hb), "H2_HB15_ATRQ5": (hb & ok & q5, ok & q5 & ~hb)}
W_ALL = ("2004-01-02", "2021-12-31")
res = {"seal": SEAL, "contract": json.load(open(f"{H}/CONTRACT.json")), "events": {"rows": len(E), "on_frame": on, "eligible": int((hb & ok).sum())}, "tests": {}}
for name, (arm, base) in ARMS.items():
    r = {"MINE": _measure(bk, arm, base, +1, WIN["MINE"], YEARS), "VERIFY": _measure(bk, arm, base, +1, WIN["VERIFY"], YEARS)}
    r["first_test"] = {"mine_delta": r["MINE"]["delta"], "stop": (r["MINE"]["delta"] is None or r["MINE"]["delta"] < 0.25)}
    log(name, "MINE", r["MINE"].get("delta"), r["MINE"].get("p_block"), r["MINE"].get("years_sign"), "| VERIFY", r["VERIFY"].get("delta"),
        r["VERIFY"].get("p_block"), r["VERIFY"].get("years_sign"))
    pooled = arm & (bk.in_window(idx, *WIN["MINE"]) | bk.in_window(idx, *WIN["VERIFY"]))
    v = verdict_v2(bk.A2[pooled], bk.D[pooled], bk.tk[pooled], ALPHA, mine_sign=np.sign(r["MINE"]["delta"] or 0), side=+1)
    r["pooled"] = v; r["pooled_delta"] = _measure(bk, arm, base, +1, W_ALL, YEARS)
    both = (r["MINE"]["delta"] or 0) > 0 and (r["VERIFY"]["delta"] or 0) > 0
    r["verdict"] = "STOP" if r["first_test"]["stop"] else (v["verdict"] if (v["verdict"] != "SUPPORTED" or both) else "WEAK")
    res["tests"][name] = r; log(name, "pooled", v, "->", r["verdict"])
# descriptive
D = {}
D["C1_HB15_vs_ctx_no_trigger"] = {w: _measure(bk, hb & ok, ctx & ok & ~hb, +1, WIN[w], YEARS) for w in ("MINE", "VERIFY")}
D["ctx_no_trigger_vs_rest"] = {w: _measure(bk, ctx & ok & ~hb, ok & ~ctx, +1, WIN[w], YEARS) for w in ("MINE", "VERIFY")}
D["HB15_ATRq1-4"] = {w: _measure(bk, hb & ok & ~q5, ok & ~q5 & ~hb, +1, WIN[w], YEARS) for w in ("MINE", "VERIFY")}
D["events_by_year"] = pd.Series(bk.D[hb & ok].astype("U4")).value_counts().sort_index().to_dict()
res["descriptive"] = D
for k_, v_ in D.items():
    if isinstance(v_, dict) and "MINE" in v_:
        log(k_, {w: (v_[w].get("delta"), v_[w].get("p_block"), v_[w].get("years_sign"), v_[w].get("n")) for w in v_})
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("DONE", {k_: v_["verdict"] for k_, v_ in res["tests"].items()})
