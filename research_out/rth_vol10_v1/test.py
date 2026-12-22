"""RTH_VOL10_V1 — sealed test. usage: backend/.venv/bin/python research_out/rth_vol10_v1/test.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, H)
import numpy as np
from rv10_common import load, run, table_md, log
bk = load()
pool = bk.ok.copy()
R = bk.R2                                                                     # Book21 R2 (15 bp) on bk.ok
out = run("RTH_VOL10_V1", H, bk, pool, R, bk.band, A2=bk.A2)
out["seal"] = SEAL
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(table_md(out)); print(json.dumps(out["tests"], indent=1, default=str)); print(json.dumps({k: out[k] for k in ("src", "join_rate_by_year")}, indent=1))
