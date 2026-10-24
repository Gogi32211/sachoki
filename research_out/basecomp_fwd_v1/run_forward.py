"""BASECOMP_FWD_V1 — FORWARD, sealed 2026-10-25 (k=1). Reads ONCE, not before 2027-10-01.
usage: python run_forward.py <seal16> [--census | --selftest | --extension]
  --census     counts only (no outcomes), any time
  --selftest   identical pipeline on an OLD window (2025-01-02..2025-06-30, already seen) — never touches the forward
               window, never writes the ledger
  --extension  the pre-registered THIN extension read (events to 2027-09-30), not before 2028-04-01"""
import os, sys, json, hashlib, datetime as dt
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
assert hashlib.sha256(open(f"{H}/frozen_common.py", "rb").read()).hexdigest()[:16] == "ccad8aaa93cb4d5b", "frozen_common.py changed"
assert hashlib.sha256(open(f"{H}/frozen_rita.py", "rb").read()).hexdigest()[:16] == "ca8571efbda472bf", "frozen_rita.py changed"
sys.path.insert(0, H); sys.path.insert(0, f"{R}/backend")
import numpy as np, pandas as pd, duckdb
import frozen_common as FC
import frozen_rita as RT
from studio.paths import db_path
from studio.db import UNIVERSE_PRIORITY_SQL as U, tf_db_path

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

FC.FIRST, FC.LAST = WIN
_a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
_mx = str(_a.execute("SELECT max(date) FROM bars").fetchone()[0])[:10]
if _mx < WIN[0]:
    _a.close(); print(json.dumps({"window": WIN, "db_max_date": _mx, "note": "no bars inside the window yet"})); raise SystemExit(0)
D = _a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v FROM bars
    WHERE universe<>'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf()
_a.close()
Bk = FC.Book(seed=20261027)
rows = []
for t, g in D.groupby("ticker", sort=False):
    if g.d.iloc[-1] < WIN[0]:
        continue
    ev = RT.compute(g.d.to_numpy(), g.o.to_numpy(float), g.h.to_numpy(float), g.l.to_numpy(float), g.c.to_numpy(float),
                    g.v.to_numpy(float), None, None)        # BASE / COMP need no intraday data
    for d, e in zip(g.d.to_numpy(), ev):
        if WIN[0] <= d <= WIN[1] and sorted(e) == ["BASE", "COMP"]:
            rows.append((t, d))
E = pd.DataFrame(rows, columns=["ticker", "d"])
E["i"] = Bk.index_of(E.ticker, E.d); E = E[E.i.notna()].copy(); E["i"] = E.i.astype(np.int64)
E = E[Bk.ok[E.i.to_numpy()]]
out = {"window": WIN, "db_max_date": _mx, "n_events_ok": int(len(E)), "n_days": int(E.d.nunique())}
if CENSUS:
    print(json.dumps(out)); raise SystemExit(0)
x = Bk.adj(E.i.to_numpy()); d = E.d.to_numpy(); m = np.isfinite(x); x, d = x[m], d[m]
days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix)
rng = np.random.default_rng(20261027); I = rng.integers(0, len(days), (2000, len(days)))
bb = s[I].sum(1) / w[I].sum(1)
out.update(n=int(len(x)), mean=round(float(x.mean()), 3), lb_5pct=round(float(np.percentile(bb, 5)), 3))
out["verdict"] = ("THIN" if len(x) < 300 else "PASS" if (out["lb_5pct"] > 0 and out["mean"] >= 0.5) else "FAIL")
if SELFTEST:
    out["note"] = "SELFTEST on an old, already-seen window — not a read"
else:
    json.dump(out, open(os.path.join(H, "RESULT_extension.json" if EXT else "RESULT.json"), "w"), indent=1)
print(json.dumps(out, indent=1))
