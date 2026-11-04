"""WICK_SEQ3_V1 — descriptive post-hoc breakdown by year and by SPY regime (user 2026-11-04: signals are time-varying,
read them per year, not only pooled over 20 years). Does not change the sealed verdict."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21
bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2; EL = bk.ok & np.isfinite(A2)


def load(path, cols):
    F = pd.read_parquet(path); r = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.astype(str).to_numpy()); F = F[r >= 0]; r = r[r >= 0]
    out = {}
    for k in cols:
        a = np.zeros(n, bool); a[r] = F[k].to_numpy(bool); out[k] = a
    return out


X = load(f"{H}/data/seq.parquet", ("wp_up", "wp_dn", "udu", "dud"))
C = load(f"{RO}/wick_wp_ctx_v1/data/ctx.parquet", ("rev", "flat", "retest"))


def cooldown(m, gap=20):
    rows = np.flatnonzero(m); keep = np.zeros(n, bool); last_t, last_i = None, -10**9
    for r in rows:
        if tk[r] != last_t or r - last_i > gap:
            keep[r] = True; last_t, last_i = tk[r], r
    return keep


def pc_of(arm, ctrl):
    c = EL & ctrl & ~arm
    cm = pd.Series(A2[c]).groupby(D[c]).mean()
    out = np.full(n, np.nan); ar = np.flatnonzero(arm); out[ar] = A2[ar] - cm.reindex(D[ar]).to_numpy()
    return out


# SPY regime per date: close vs EMA200 on the day before the event (known at t)
# SPY is not in the stitched stock frame: last hourly close per day, hist 1h (2003-21) + massive 1h (2022+)
import duckdb
S1 = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_SPY.parquet", columns=["date", "close"])
S1["d"] = S1.date.astype(str).str[:10]; S1 = S1.groupby("d", as_index=False).close.last()          # 2003-09 .. 2021-12
_a = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
S2 = _a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); _a.close()
S = pd.concat([S1, S2[S2.d > S1.d.max()]]).sort_values("d").reset_index(drop=True)
print("SPY days", len(S), S.d.iloc[0], S.d.iloc[-1])
e = S.close.ewm(span=200, adjust=False).mean()
reg = pd.Series(np.where(S.close.to_numpy() > e.to_numpy(), "bull", "bear"), index=S.d)
REG = reg.reindex(pd.Series(D)).to_numpy()


def cell(m, x):
    v = x[m]; f = np.isfinite(v); v = v[f]; d = D[m][f]
    if len(v) < 30:
        return None
    dm = pd.Series(v).groupby(d).mean()
    se = dm.std(ddof=1) / np.sqrt(len(dm)) if len(dm) > 1 else np.nan
    # centre = mean of day means (each day counts once — the unit the CI is about); event mean kept beside it
    return {"n": int(len(v)), "days": int(len(dm)), "ev_mean": round(float(v.mean()), 2), "mean": round(float(dm.mean()), 2),
            "lo": round(float(dm.mean() - 1.96 * se), 2), "hi": round(float(dm.mean() + 1.96 * se), 2)}


Y = pd.Series(D).str[:4].to_numpy()
ARMS = {"↑↓↑": (X["udu"], X["wp_up"]), "↓↑↓": (X["dud"], X["wp_dn"]), "single WP↑": (X["wp_up"], None),
        "↑↓↑ & rev": (X["udu"] & C["rev"], X["wp_up"] & C["rev"]), "↑↓↑ & retest": (X["udu"] & C["retest"], X["wp_up"] & C["retest"])}
R = {}
for name, (raw, ctrl) in ARMS.items():
    raw = raw & EL; m = cooldown(raw); pc = pc_of(raw, ctrl) if ctrl is not None else None
    R[name] = {"years": {y: {"A2": cell(m & (Y == y), A2), "PC": cell(m & (Y == y), pc) if pc is not None else None} for y in sorted(set(Y))},
               "regime": {g: {"A2": cell(m & (REG == g), A2), "PC": cell(m & (REG == g), pc) if pc is not None else None} for g in ("bull", "bear")}}
json.dump(R, open(f"{H}/RESULT_by_year.json", "w"), indent=1, ensure_ascii=False)
for name, r in R.items():
    print("\n##", name)
    for y, c in r["years"].items():
        a, p = c["A2"], c["PC"]
        if a:
            sig = "*" if a["lo"] > 0 or a["hi"] < 0 else " "
            print(f"{y} n{a['n']:6d} A2 {a['mean']:+6.2f} [{a['lo']:+.2f},{a['hi']:+.2f}]{sig}" + (f"  PC {p['mean']:+6.2f} [{p['lo']:+.2f},{p['hi']:+.2f}]{'*' if p['lo'] > 0 or p['hi'] < 0 else ''}" if p else ""))
    for g, c in r["regime"].items():
        a, p = c["A2"], c["PC"]
        if a:
            print(f"SPY {g}: n{a['n']} day-mean A2 {a['mean']:+.2f} [{a['lo']:+.2f},{a['hi']:+.2f}]" + (f"  PC {p['mean']:+.2f} [{p['lo']:+.2f},{p['hi']:+.2f}]" if p else ""))
