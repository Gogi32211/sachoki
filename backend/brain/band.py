"""brain/band.py — "is this normal?" band for the live paper book (2026-11-26, user "ki, aawyve").

Question it answers: after N trading days, is the live account's result inside what the same kind of account produced on
20 years of independent history — or outside it? Descriptive only: it changes no rule, gate, size or exit.

Reference account: research_out/phase2_hist_v1/equity_equal_no_mult.parquet — the 2004-21 replay of the Brain (10 equal
slots, pullback entry, Book exit = 15 % hard stop + ATR×12 trail + 60-bar time stop, marked to market daily; +3.4 %/yr,
max DD −58 %, see memory project_hist_retest_20y). Every start day t and every length L (1..MAX_L sessions) gives one
window: account return eq[t+L]/eq[t] − 1 and the same minus SPY's price return over the same days ("vs SPY"). Windows are
also split by the market state at the start (SPY close < its EMA200 = 'down', else 'up') — the live book started in 'down'.
Overlapping windows are fine for a percentile band (they are not used as independent tests).

  build  →  data/brain_band.json   {L: {cut: {abs: [101 quantiles], ex: [101 quantiles], n}}}   (static, ~5 s)
  live() →  where the live book sits: percentile of its own return and of its return vs SPY at its own L

CLI (from backend/):  .venv/bin/python -m brain.band build      .venv/bin/python -m brain.band show
"""
from __future__ import annotations
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
EQ = os.path.join(ROOT, "research_out", "phase2_hist_v1", "equity_equal_no_mult.parquet")
SPY_DB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"   # same SPY the account study used
OUT = os.path.join(ROOT, "data", "brain_band.json")
MAX_L = 126
Q = [i / 100 for i in range(101)]
BAND_START = "2026-10-23"     # the live book_equal era: equity line of reports/brain_daily/history.json is measured from here


def build() -> dict:
    import numpy as np
    import pandas as pd
    E = pd.read_parquet(EQ)
    E["d"] = E.d.astype(str).str[:10]
    import duckdb
    c = duckdb.connect(SPY_DB, read_only=True)
    try:
        S = c.execute("SELECT CAST(date AS VARCHAR)[:10] d, any_value(close) AS c FROM bars WHERE ticker = 'SPY' "
                      "GROUP BY 1 ORDER BY 1").fetchdf().rename(columns={"c": "close"})
    finally:
        c.close()
    S["ema200"] = S.close.ewm(span=200, adjust=False).mean()
    J = E.merge(S[["d", "close", "ema200"]], on="d", how="inner").sort_values("d").reset_index(drop=True)
    eq, spy = J["eq"].to_numpy(float), J["close"].to_numpy(float)
    down = (J.close < J.ema200).to_numpy()
    warm = np.arange(len(J)) >= 200                                   # EMA200 needs its warm-up before 'down' means anything
    out = {"source": os.path.relpath(EQ, ROOT), "first": J.d.iloc[0], "last": J.d.iloc[-1], "days": int(len(J)),
           "note": "10-slot book_equal replay 2004-21 (pullback, 15 % stop, ATR×12 trail, 60-bar time), daily MTM", "L": {}}
    for L in range(1, MAX_L + 1):
        a = eq[L:] / eq[:-L] - 1
        s = spy[L:] / spy[:-L] - 1
        ex = a - s
        st = down[:-L]
        w = warm[:-L]
        cuts = {"all": np.ones(len(a), bool), "down": st & w, "up": ~st & w}
        out["L"][str(L)] = {c: {"n": int(m.sum()),
                                "abs": [round(float(x) * 100, 3) for x in np.quantile(a[m], Q)],
                                "ex": [round(float(x) * 100, 3) for x in np.quantile(ex[m], Q)]}
                            for c, m in cuts.items() if m.sum() >= 50}
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w") as f:
        json.dump(out, f)
    return out


def _load() -> dict:
    if not os.path.exists(OUT):
        return build()
    with open(OUT) as f:
        return json.load(f)


def pctile(qs: list, v: float) -> float:
    """percentile (0-100) of value v inside a 101-point quantile list (linear between points)."""
    import numpy as np
    return float(np.interp(v, qs, Q)) * 100


def live(equity_start: float, equity_now: float, spy_start: float, spy_now: float, L: int, cut: str = "down") -> dict:
    B = _load()
    L = max(1, min(MAX_L, int(L)))
    cell = B["L"][str(L)].get(cut) or B["L"][str(L)]["all"]
    a = (equity_now / equity_start - 1) * 100
    ex = a - (spy_now / spy_start - 1) * 100
    q = lambda arr, p: arr[int(p)]
    return {"L": L, "cut": cut, "n_windows": cell["n"],
            "live_abs": round(a, 2), "live_ex": round(ex, 2),
            "pct_abs": round(pctile(cell["abs"], a), 1), "pct_ex": round(pctile(cell["ex"], ex), 1),
            "abs_p5": q(cell["abs"], 5), "abs_p25": q(cell["abs"], 25), "abs_p50": q(cell["abs"], 50),
            "abs_p75": q(cell["abs"], 75), "abs_p95": q(cell["abs"], 95),
            "ex_p5": q(cell["ex"], 5), "ex_p25": q(cell["ex"], 25), "ex_p50": q(cell["ex"], 50),
            "ex_p75": q(cell["ex"], 75), "ex_p95": q(cell["ex"], 95)}


def band_rows(cut: str = "down", step: int = 1) -> list:
    """one row per L for the dashboard chart: p5 / p25 / p50 / p75 / p95 of the account return and of return vs SPY."""
    B = _load()
    rows = []
    for L in range(1, MAX_L + 1, step):
        c = B["L"][str(L)].get(cut) or B["L"][str(L)]["all"]
        rows.append({"L": L, "cut": cut, "n": c["n"],
                     **{f"abs_p{p}": c["abs"][p] for p in (5, 25, 50, 75, 95)},
                     **{f"ex_p{p}": c["ex"][p] for p in (5, 25, 50, 75, 95)}})
    return rows


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "build":
        b = build()
        print("built", OUT, b["first"], b["last"], b["days"], "days")
    for L in (5, 10, 23, 40, 60, 126):
        c = _load()["L"][str(L)]
        print(L, {k: (v["n"], v["abs"][5], v["abs"][50], v["abs"][95], "| ex", v["ex"][5], v["ex"][50], v["ex"][95]) for k, v in c.items()})
