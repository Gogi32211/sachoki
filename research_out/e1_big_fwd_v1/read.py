"""E1_BIG_FWD_V1 — the forward read. usage (repo root):
    backend/.venv/bin/python research_out/e1_big_fwd_v1/read.py <seal16> interim|final   (refuses before its date; final writes READ_LEDGER.json ONCE)
    backend/.venv/bin/python research_out/e1_big_fwd_v1/read.py --dry LO HI [src]         (pre-seal dry run on PAST events: code + power check)
Events = data/e1_events.parquet rows with ar ≥ 6 and liq (the nightly backend/earn_e1.py store; forward rows come from its live SEC path).
Outcome = analytics lake R_book60 (Book exit, entry next open) minus the same-day mean R_book60 of lake-eligible bars (Protocol v3 M),
matured by the lake's last day. Join on (sym, d)."""
import os, sys, json, hashlib, time
H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_); ROOT = os.path.dirname(RO)
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(RO, "protocol_v2"))
import numpy as np, pandas as pd  # noqa: E401
DRY = sys.argv[1] == "--dry"; today = time.strftime("%Y-%m-%d")
if DRY:
    LO, HI = sys.argv[2], sys.argv[3]; SRC = sys.argv[4] if len(sys.argv) > 4 else None; HALVES = None; MODE = "dry"
else:
    SEAL = hashlib.sha256(open(f"{H_}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
    SPEC = json.load(open(f"{H_}/spec.json")); W = SPEC["windows"]; MODE = sys.argv[2]; SRC = "live"
    if MODE == "interim":
        LO, HI = W["halves"][0]; assert today >= W["interim_descriptive_on_or_after"], "too early"
    else:
        LO, HI = W["FORWARD"]; assert today >= W["read_on_or_after"], "too early"
        assert not os.path.exists(f"{H_}/READ_LEDGER.json"), "already read"
    HALVES = W["halves"]
from analytics import paths  # noqa: E402
from book2 import block_bound, day_bound  # noqa: E402

E = pd.read_parquet(os.path.join(ROOT, "data", "e1_events.parquet"))
E = E[(E.d >= LO) & (E.d <= HI) & (E.ar >= 6) & E.liq.astype(bool)]
if SRC:
    E = E[E.src == SRC]
O = pd.read_parquet(paths.OUTCOMES, columns=["sym", "d", "R_book60", "matured_book60", "eligible"])
O["d"] = O.d.astype(str); ok = O.eligible & O.R_book60.notna() & O.matured_book60.notna()
mu = O[ok].groupby("d").R_book60.mean()
O["M"] = O.R_book60 - O.d.map(mu)
J = E.merge(O[["sym", "d", "R_book60", "M", "matured_book60", "eligible"]], left_on=["ticker", "d"], right_on=["sym", "d"], how="left")
match = float(J.R_book60.notna().mean()) if len(J) else float("nan")
X = J[J.eligible.fillna(False).astype(bool) & J.M.notna()].copy()


def stat(Y):
    if len(Y) < 10:
        return {"n": int(len(Y))}
    x, d = Y.M.to_numpy(float), Y.d.to_numpy()
    top = Y.groupby("ticker").M.sum().sort_values(ascending=False).index[:10]
    return {"n": int(len(Y)), "days": int(Y.d.nunique()), "tickers": int(Y.ticker.nunique()), "M": round(float(x.mean()), 3), "M_med": round(float(np.median(x)), 3),
            "raw": round(float(Y.R_book60.mean()), 3), "raw_med": round(float(Y.R_book60.median()), 3), "up": round(float((Y.R_book60 > 0).mean() * 100), 1),
            "block_bound5": round(float(block_bound(x, d, 0.05, +1)), 3), "day_bound5": round(float(day_bound(x, d, 0.05, +1)), 3),
            "boot_se": round(float(np.std([x[np.random.default_rng(s).integers(0, len(x), len(x))].mean() for s in range(500)])), 3),
            "drop_top10_tickers": round(float(Y[~Y.ticker.isin(top)].M.mean()), 3)}


res = {"mode": MODE, "read_on": today, "window": [LO, HI], "src": SRC, "events": int(len(E)), "lake_match": round(match, 4), "all": stat(X)}
if HALVES:
    res["halves"] = {f"{a}..{b}": stat(X[(X.d >= a) & (X.d <= b)]) for a, b in HALVES}
if MODE == "final":
    a = res["all"]; hv = [v.get("M", -1) for v in res["halves"].values()]
    conf = a.get("M", -9) >= 0.19 and a.get("block_bound5", -9) > 0 and a.get("days", 0) >= 100 and a.get("tickers", 0) >= 100 and all(h > 0 for h in hv)
    res["verdict"] = "CONFIRMED" if conf else ("WEAK" if a.get("M", -9) > 0 and all(h > 0 for h in hv) else "NULL")
    json.dump({**res, "seal": SEAL}, open(f"{H_}/READ_LEDGER.json", "w"), indent=1)
print(json.dumps(res, indent=1))
