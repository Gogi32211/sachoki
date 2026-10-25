"""GEX_FWD_V1 — FORWARD, sealed 2026-10-25 (k=4). Reads ONCE, not before 2027-04-01.
usage: python run_forward.py <seal16> [--census | --extension]"""
import os, sys, json, hashlib, datetime as dt
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
assert hashlib.sha256(open(f"{H}/frozen_common.py", "rb").read()).hexdigest()[:16] == "ccad8aaa93cb4d5b", "frozen_common.py changed"
sys.path.insert(0, H); sys.path.insert(0, f"{R}/backend")
import numpy as np, pandas as pd
import frozen_common as FC

CENSUS, EXT = "--census" in sys.argv, "--extension" in sys.argv
WIN, READ_AFTER = ("2026-07-21", "2026-12-31"), "2027-04-01"
if EXT:
    WIN, READ_AFTER = ("2026-07-21", "2027-06-30"), "2027-10-01"
LEDGER = os.path.join(H, "READ_LEDGER.json"); today = dt.date.today().isoformat()

G = pd.read_parquet(f"{R}/data/gex_edge_log.parquet")
G["date"] = pd.to_datetime(G.date).dt.strftime("%Y-%m-%d")
G = G.drop_duplicates(["date", "ticker", "edge"]).sort_values(["ticker", "edge", "date"]).reset_index(drop=True)
dates = np.array(sorted(G.date.unique())); dpos = {d: k for k, d in enumerate(dates)}
G["dp"] = G.date.map(dpos)
prev = G.groupby(["ticker", "edge"]).dp.shift(1)
G = G[(prev.isna()) | (G.dp - prev > 5)]                                 # first appearance within 5 log dates
G = G[(G.date >= WIN[0]) & (G.date <= WIN[1])].reset_index(drop=True)
G["H1"] = np.where(G.regime.isin(["negative", "positive"]), G.regime == "negative", np.nan)
G["H2"] = np.where(G.dist_putwall.notna(), (G.dist_putwall >= -2) & (G.dist_putwall <= 0), np.nan)
G["H3"] = np.where(G.dist_flip.notna(), G.dist_flip > 0, np.nan)
G["H4"] = np.where(G.vrp.notna() & (G.vrp > 0), G.vrp <= 0.65, np.nan)
HS = ["H1", "H2", "H3", "H4"]
out = {"window": WIN, "log_max_date": str(dates[-1]), "events": int(len(G)), "days": int(G.date.nunique()),
       "flagged": {h: int((G[h] == 1).sum()) for h in HS}}
if CENSUS:
    print(json.dumps(out)); raise SystemExit(0)
if today < READ_AFTER:
    raise SystemExit(f"refusing: forward read not before {READ_AFTER} (today {today}); use --census")
led = json.load(open(LEDGER)) if os.path.exists(LEDGER) else {"reads": []}
kind = "extension" if EXT else "main"
if any(r.get("kind") == kind for r in led["reads"]):
    raise SystemExit(f"refusing: the {kind} read was already done (see READ_LEDGER.json)")
led["reads"].append({"at": dt.datetime.now().isoformat(timespec="seconds"), "seal": SEAL, "kind": kind})
json.dump(led, open(LEDGER, "w"), indent=1)

FC.FIRST, FC.LAST = WIN
Bk = FC.Book(seed=20261105)
G["i"] = Bk.index_of(G.ticker, G.date); G = G[G.i.notna()].copy(); G["i"] = G.i.astype(np.int64)
G = G[Bk.ok[G.i.to_numpy()]].copy(); G["adj"] = Bk.adj(G.i.to_numpy()); G = G[np.isfinite(G.adj)].reset_index(drop=True)
rng = np.random.default_rng(20261105); LO = 100 * 0.05 / 4


def strat(df, h, w):
    f = df[h].to_numpy() == 1
    g = pd.DataFrame({"e": df.edge.to_numpy(), "f": f, "x": df.adj.to_numpy() * w, "w": w}).groupby(["e", "f"])[["x", "w"]].sum().unstack("f")
    cnt = df.groupby(["edge", df[h] == 1]).size().unstack(fill_value=0)
    keep = cnt.index[(cnt.get(True, 0) >= 5) & (cnt.get(False, 0) >= 5)]
    g = g.reindex(keep); m = g["x"] / g["w"]; nf = g["w"][True]
    ok = m[True].notna() & m[False].notna() & (nf > 0)
    return float((nf[ok] * (m[True][ok] - m[False][ok])).sum() / nf[ok].sum()) if ok.any() else np.nan


res = {}
for h in HS:
    df = G[G[h].notna()].reset_index(drop=True)
    days, di = np.unique(df.date.to_numpy(), return_inverse=True)
    est = strat(df, h, np.ones(len(df)))
    bb = np.array([strat(df, h, np.bincount(rng.integers(0, len(days), len(days)), minlength=len(days)).astype(float)[di]) for _ in range(2000)])
    lo, hi = np.nanpercentile(bb, [LO, 100 - LO]); nf = int((df[h] == 1).sum()); nd = int(df[df[h] == 1].date.nunique())
    v = "THIN" if (nf < 300 or nd < 40) else ("PASS" if (est >= 1.0 and lo > 0) else ("VETO_SIGNAL" if (est <= -1.0 and hi < 0) else "FAIL"))
    per = df.groupby(["edge", df[h] == 1]).adj.agg(["mean", "size"]).unstack()
    per = per[per[("size", True)] >= 50] if ("size", True) in per else per.iloc[0:0]
    res[h] = {"n_flag": nf, "days_flag": nd, "n_other": int((df[h] == 0).sum()), "within_setup_diff": round(est, 3),
              "lb": round(float(lo), 3), "ub": round(float(hi), 3), "raw_flag": round(float(df.adj[df[h] == 1].mean()), 3),
              "raw_other": round(float(df.adj[df[h] == 0].mean()), 3),
              "per_setup": {e: {"flag": round(float(r[("mean", True)]), 2), "other": round(float(r[("mean", False)]), 2), "n_flag": int(r[("size", True)])}
                            for e, r in per.iterrows()}, "verdict": v}
out["results"] = res
json.dump(out, open(os.path.join(H, "RESULT_extension.json" if EXT else "RESULT.json"), "w"), indent=1, default=str)
print(json.dumps(out, indent=1, default=str))
