"""CYCLE_Z2T1_FWD_V1 — FORWARD, sealed 2026-10-25 (k=1). Reads ONCE, not before 2027-10-01.
usage: python run_forward.py <seal16> [--census | --selftest | --extension]"""
import os, sys, json, hashlib, datetime as dt
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
assert hashlib.sha256(open(f"{H}/frozen_common.py", "rb").read()).hexdigest()[:16] == "ccad8aaa93cb4d5b", "frozen_common.py changed"
sys.path.insert(0, H); sys.path.insert(0, f"{R}/backend")
import numpy as np, pandas as pd, duckdb
from numba import njit
import frozen_common as FC
from studio.paths import db_path
from studio.db import UNIVERSE_PRIORITY_SQL as U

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
_mx = str(_a.execute("SELECT max(date) FROM bars").fetchone()[0])[:10]
if _mx < WIN[0]:
    _a.close(); print(json.dumps({"window": WIN, "db_max_date": _mx, "note": "no bars inside the window yet"})); raise SystemExit(0)
FC.FIRST, FC.LAST = WIN
Bk = FC.Book(seed=20261103); n = Bk.n; tk = Bk.tk; D = Bk.D
X = _a.execute(f"""SELECT ticker, t_sig, z_sig, rsi_14 FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); _a.close()
assert len(X) == n and (X.ticker.to_numpy() == tk).all()
rsi = X.rsi_14.to_numpy(float); t_ = X.t_sig.fillna("").astype(str).to_numpy(); z_ = X.z_sig.fillna("").astype(str).to_numpy()
tz = np.where(t_ != "", t_, z_)


@njit(cache=False)
def w3_points(rsi, hi, cl, starts, ends_of):
    o = np.full((len(starts), 2), -1.0)
    for q in range(len(starts)):
        u = starts[q]; end = ends_of[u]; p = -1; h = hi[u]
        for j in range(u, min(u + 41, end)):
            if rsi[j] < 50: p = j; break
            h = max(h, hi[j])
        if p < 0: continue
        r = -1
        for k in range(p, min(p + 31, end)):
            if rsi[k] >= 50: r = k; break
            if rsi[k] < 40: break
        if r < 0 or r + 21 >= end: continue
        y = 0.0
        for k in range(r + 1, r + 21):
            if cl[k] > h: y = 100.0; break
            if rsi[k] < 40: break
        o[q, 0] = r; o[q, 1] = y
    return o


same1 = np.r_[False, tk[1:] == tk[:-1]]; prev = np.r_[np.nan, rsi[:-1]]
starts = np.flatnonzero(same1 & (rsi >= 60) & (prev < 60) & (D >= "2021-06-01")).astype(np.int64)
o = w3_points(rsi, Bk.h, Bk.c, starts, Bk.ends_of); o = o[o[:, 0] >= 0]
P = pd.DataFrame({"i": o[:, 0].astype(np.int64), "y": o[:, 1]}).drop_duplicates("i")
P = P[Bk.ok[P.i.to_numpy()]].reset_index(drop=True); i = P.i.to_numpy()
theme = np.isin(tz[i], ["T1", "T1G"])
zprev = np.zeros(len(i), bool)
for lag in range(1, 5):
    ok = (i - lag >= 0) & (tk[np.maximum(i - lag, 0)] == tk[i]); zprev |= ok & np.isin(tz[np.maximum(i - lag, 0)], ["Z2", "Z2G"])
P["theme"] = theme & zprev; P["d"] = D[i]; P["ticker"] = tk[i]
hh = pd.Series(Bk.h).groupby(Bk.tk).transform(lambda s: s.shift(1).rolling(40, min_periods=10).max()).to_numpy()
P["rsi"] = rsi[i]; P["dist"] = (hh[i] / Bk.c[i] - 1) / Bk.atrp[i]
out = {"window": WIN, "db_max_date": _mx, "n_points": int(len(P)), "n_theme": int(P.theme.sum()), "theme_share": round(float(P.theme.mean()), 4) if len(P) else None}
if CENSUS:
    print(json.dumps(out)); raise SystemExit(0)
P["adj"] = Bk.adj(P.i.to_numpy()); P = P[np.isfinite(P.adj) & np.isfinite(P.dist) & np.isfinite(P.rsi)].reset_index(drop=True)
P["st"] = pd.qcut(P.rsi, 5, labels=False, duplicates="drop") * 5 + pd.qcut(P.dist, 5, labels=False, duplicates="drop")


def strat(df, col, w=None):
    w = np.ones(len(df)) if w is None else w
    g = pd.DataFrame({"st": df.st.to_numpy(), "t": df.theme.to_numpy(), "x": df[col].to_numpy() * w, "w": w}).groupby(["st", "t"])[["x", "w"]].sum()
    g = g.unstack("t"); m = g["x"] / g["w"]
    if True not in m.columns or False not in m.columns: return np.nan
    nt = g["w"][True]; ok = m[True].notna() & m[False].notna() & (nt > 0)
    return float((nt[ok] * (m[True][ok] - m[False][ok])).sum() / nt[ok].sum()) if ok.any() else np.nan


est = strat(P, "adj")
days, di = np.unique(P.d.to_numpy(), return_inverse=True); rng = np.random.default_rng(20261103)
bb = np.array([strat(P, "adj", np.bincount(rng.integers(0, len(days), len(days)), minlength=len(days)).astype(float)[di]) for _ in range(2000)])
out.update(n=int(P.theme.sum()), strat_diff_adj=round(est, 3), lb_5=round(float(np.nanpercentile(bb, 5)), 3),
           raw_adj_theme=round(float(P.adj[P.theme].mean()), 3), raw_adj_other=round(float(P.adj[~P.theme].mean()), 3),
           breakout_theme=round(float(P.y[P.theme].mean()), 1), breakout_other=round(float(P.y[~P.theme].mean()), 1),
           strat_diff_breakout=round(strat(P, "y"), 2), tickers=P.ticker[P.theme].value_counts().head(15).to_dict())
out["verdict"] = "THIN" if out["n"] < 100 else ("PASS" if (out["lb_5"] > 0 and est >= 1.0) else "FAIL")
if SELFTEST:
    out["note"] = "SELFTEST on an old, already-seen window — not a read"
else:
    json.dump(out, open(os.path.join(H, "RESULT_extension.json" if EXT else "RESULT.json"), "w"), indent=1, default=str)
print(json.dumps(out, indent=1, default=str))
