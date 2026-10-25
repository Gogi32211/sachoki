"""ACCTR_FWD_V1 — FORWARD, sealed 2026-10-25 (k=1). Reads ONCE, not before 2027-10-01.
usage: python run_forward.py <seal16> [--census | --selftest | --extension]"""
import os, sys, json, hashlib, datetime as dt
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
assert hashlib.sha256(open(f"{H}/frozen_common.py", "rb").read()).hexdigest()[:16] == "ccad8aaa93cb4d5b", "frozen_common.py changed"
sys.path.insert(0, H); sys.path.insert(0, f"{R}/backend")
import numpy as np, pandas as pd, duckdb
import frozen_common as FC
from studio.paths import db_path

CENSUS, SELFTEST, EXT = "--census" in sys.argv, "--selftest" in sys.argv, "--extension" in sys.argv
WIN, READ_AFTER = ("2026-10-26", "2027-03-31"), "2027-10-01"
if EXT:
    WIN, READ_AFTER = ("2026-10-26", "2027-09-30"), "2028-04-01"
if SELFTEST:
    WIN = ("2025-01-02", "2025-06-30")
LEDGER = os.path.join(H, "READ_LEDGER.json"); today = dt.date.today().isoformat()
if not (CENSUS or SELFTEST):
    if today < READ_AFTER:
        raise SystemExit(f"refusing: forward read not before {READ_AFTER} (today {today}); use --census")
    led = json.load(open(LEDGER)) if os.path.exists(LEDGER) else {"reads": []}
    kind = "extension" if EXT else "main"
    if any(r.get("kind") == kind for r in led["reads"]):
        raise SystemExit(f"refusing: the {kind} read was already done (see READ_LEDGER.json)")
    led["reads"].append({"at": dt.datetime.now().isoformat(timespec="seconds"), "seal": SEAL, "kind": kind})
    json.dump(led, open(LEDGER, "w"), indent=1)

_a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
_mx = str(_a.execute("SELECT max(date) FROM bars").fetchone()[0])[:10]; _a.close()
if _mx < WIN[0]:
    print(json.dumps({"window": WIN, "db_max_date": _mx, "note": "no bars inside the window yet"})); raise SystemExit(0)
FC.FIRST, FC.LAST = WIN
Bk = FC.Book(seed=20261029)
_a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
from studio.db import UNIVERSE_PRIORITY_SQL as U
W = _a.execute(f"""SELECT ticker, wyc_phase FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); _a.close()
assert len(W) == Bk.n and (W.ticker.to_numpy() == Bk.tk).all()
on = W.wyc_phase.fillna("").to_numpy() == "ACC_TR"; same = np.r_[False, Bk.tk[1:] == Bk.tk[:-1]]
ix = np.flatnonzero(on & ~(np.r_[False, on[:-1]] & same) & Bk.ok)
F = pd.DataFrame({"i": ix, "ticker": Bk.tk[ix], "d": Bk.D[ix]}); F["pin"] = True; F["setup"] = "ACC_TR"
out = {"window": WIN, "db_max_date": _mx, "n_events": int(len(F))}
if CENSUS:
    print(json.dumps(out)); raise SystemExit(0)
F["adj"] = Bk.adj(F.i.to_numpy()); F = F[np.isfinite(F.adj.to_numpy())]
P = F[F.pin]; x = P.adj.to_numpy(); d = P.d.to_numpy()
days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix)
rng = np.random.default_rng(20261029); I = rng.integers(0, len(days), (2000, len(days))); bb = s[I].sum(1) / w[I].sum(1)
out.update(n=int(len(x)), mean=round(float(x.mean()), 3), ub_95=round(float(np.percentile(bb, 95)), 3),
           
           by_setup=P.groupby("setup").adj.agg(["mean", "size"]).round(3).sort_values("size", ascending=False).head(8).to_dict("index"),
           tickers=P.ticker.value_counts().head(15).to_dict())
out["verdict"] = "THIN" if len(x) < 150 else ("PASS" if (out["ub_95"] < 0 and out["mean"] <= -1.0) else "FAIL")
if SELFTEST:
    out["note"] = "SELFTEST on an old, already-seen window — not a read"
else:
    json.dump(out, open(os.path.join(H, "RESULT_extension.json" if EXT else "RESULT.json"), "w"), indent=1, default=str)
print(json.dumps(out, indent=1, default=str))
