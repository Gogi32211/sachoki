"""RTH_VOL10_SUB8_V1 — sealed test. usage: backend/.venv/bin/python research_out/rth_vol10_sub8_v1/test.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/rth_vol10_v1")
import numpy as np
from rv10_common import load, sub8_ok, outcome, run, excess, arms, stats, table_md, log
bk = load()
pool = sub8_ok(bk, guard=True); log("sub-8 pool", int(pool.sum()))
band = np.where(bk.c_px >= 3, 2, np.where(bk.c_px >= 1, 1, 0))
R = outcome(bk, pool, 0.005)


def extra(bk, pool, AR, W, A3):
    o = {}
    R15 = outcome(bk, pool, 0.0015); A315, M15 = excess(bk, R15, pool, band)
    o["cost_15bp_POOLED"] = {k: stats(bk, AR[k] & W["POOLED"], R15, A315, M15) for k in ("RTH10", "AHDEP10", "ALL10", "ORDINARY")}
    p2 = sub8_ok(bk, guard=False); R2 = outcome(bk, p2, 0.005); A3b, Mb = excess(bk, R2, p2, band); _, AR2 = arms(bk, p2)
    o["no_badprint_guard_POOLED"] = {k: stats(bk, AR2[k] & W["POOLED"], R2, A3b, Mb) for k in ("RTH10", "AHDEP10", "ALL10", "POOL")}
    o["pool_no_guard_n"] = int(p2.sum())
    return o


out = run("RTH_VOL10_SUB8_V1", H, bk, pool, R, band, extra=extra)
out["seal"] = SEAL
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(table_md(out)); print(json.dumps(out["tests"], indent=1, default=str))
print(json.dumps({k: out[k] for k in ("src", "join_rate_by_year", "cost_15bp_POOLED", "no_badprint_guard_POOLED")}, indent=1))
