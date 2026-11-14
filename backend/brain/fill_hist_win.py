"""brain/fill_hist_win.py — give every live edge without a historical win% one, so calibrate()'s Bayesian blend has a prior.

User 2026-11-14 ("ki, a) gaakete"): 33 of 58 live edges had no stats.win, so learn._posterior_win() fell back to the raw
realized win with no shrinkage, and automatic demotion (n >= 8, posterior < 45 %) became a coin-toss trigger.

Source = the same path-sim learn.revalidate() uses (edge_replay frame, book exit: trail ATR×12, 60 bars), trades that
entered at least `settle_days` before as_of (right-edge censoring), win = share of TRADES with ret > 0 (the realized
side, learn.outcome_stats(), is trade-level too). Only edges with NO stats.win are touched; existing values are kept.
Provenance goes to stats.win_src. Dry-run by default; --apply writes the registry. Heavy (edge_replay frame) — run
only when no nightly / 20-year job is running.
"""
from __future__ import annotations
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def main(apply: bool, months: int = 64, settle_days: int = 90, min_trades: int = 30) -> dict:
    import pandas as pd
    import edge_replay as er
    from brain import registry
    from datetime import date as _d

    grp, as_of = er._frame(int(months), 3_000_000)
    cut = pd.Timestamp(as_of) - pd.Timedelta(days=settle_days)
    rows = []
    for e in registry.live_edges():
        st = e.get("stats") or {}
        if st.get("win") is not None:
            continue
        rec = {"edge": e["id"], "tier": e.get("tier"), "col": e.get("col")}
        if not e.get("col"):
            rec["skip"] = "no signal column"
            rows.append(rec); continue
        try:
            tr = er._pathsim(grp, e["col"], "trail", 0.10, 0.25, 0.25, 60, atr_k=12.0)
        except Exception as ex:
            rec["skip"] = f"pathsim failed: {ex}"
            rows.append(rec); continue
        if len(tr):
            tr = tr[pd.to_datetime(tr["date_in"]) <= cut]
        n = int(len(tr))
        rec.update({"n": n, "days": int(pd.to_datetime(tr["date_in"]).nunique()) if n else 0})
        if n < min_trades:
            rec["skip"] = f"only {n} settled trades (< {min_trades})"
            rows.append(rec); continue
        win = round(100 * float((tr["ret"] > 0).mean()), 1)
        rec["win"] = win
        if apply:
            registry.register({"id": e["id"], "stats": {**st, "win": win,
                               "win_src": f"pathsim {months}m trail ATR×12 60b, n={n}, entries ≤ {cut.date()}, "
                                          f"filled {_d.today().isoformat()} (fill_hist_win.py)"}})
        rows.append(rec)
    return {"applied": apply, "as_of": str(as_of), "cut": str(cut.date()), "edges": rows}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    print(json.dumps(main(a.apply), indent=1, ensure_ascii=False, default=str))
