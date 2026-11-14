"""brain/learn.py — the self-learning loop. The brain improves itself from two feedbacks:

  1. its OWN mistakes  — closed trades in journal.py: realized win/PnL per edge, blended with the
     historical prior (Bayesian shrinkage). As real trades accumulate they pull confidence toward
     what ACTUALLY happened; a decayed edge is demoted (core->watch->retired), a proven one promoted.
  2. the DATA          — a live edge whose trailing-12-month path-sim (day-clustered) falls below 40 % of its
     own history, or below 0, is flagged as weakened, independent of whether we traded it.

Everything is written ONLY to the brain's own files (registry findings.json + learning.json) — it
reads market data and its own history, and touches nothing in the live app. Its growing memory is
learning.json: an append-only log of every observation + action, so the brain remembers WHY it
changed its mind. calibrate(apply=False) is a dry-run; apply=True commits.
"""
from __future__ import annotations
from .runlog import logged as _rl_logged
import json
import os
from collections import defaultdict

from . import registry, journal

_DIR = os.path.dirname(os.path.abspath(__file__))
_LOG = os.path.join(_DIR, "learning.json")

PRIOR_STRENGTH = 20        # ~trades before realized outcomes move confidence meaningfully
DEMOTE_WIN = 0.45          # posterior win below this (with enough n) -> demote
PROMOTE_WIN = 0.58         # watch edge whose posterior win clears this -> propose promote
TIER_DOWN = {"core": "watch", "watch": "retired"}
TIER_UP = {"watch": "core"}


def _log_read() -> list:
    if not os.path.exists(_LOG):
        return []
    with open(_LOG) as f:
        return json.load(f)


def _log_append(entry: dict) -> None:
    log = _log_read()
    log.append(entry)
    with open(_LOG, "w") as f:
        json.dump(log, f, indent=2, ensure_ascii=False)
        f.write("\n")


def learning_log() -> list:
    """The brain's own memory of what it has learned (why it changed its mind)."""
    return _log_read()


def outcome_stats() -> dict:
    """Per-edge realized performance from the brain's OWN closed trades."""
    closed = journal._load()["closed"]
    by = defaultdict(list)
    for c in closed:
        by[c.get("edge", "?")].append(c)
    out = {}
    for edge, trades in by.items():
        rets = [(t["exit"] / t["entry"] - 1) for t in trades if t.get("entry")]
        wins = sum(1 for r in rets if r > 0)
        out[edge] = {
            "n": len(trades),
            "realized_win": round(wins / len(trades), 3) if trades else None,
            "realized_median": round(100 * sorted(rets)[len(rets) // 2], 2) if rets else None,
            "realized_pnl": round(sum(t.get("pnl", 0) for t in trades), 2),
        }
    return out


def _posterior_win(hist_win: float | None, realized_win: float | None, n: int) -> float | None:
    """Bayesian blend: prior (historical) shrinks toward realized as n grows."""
    if hist_win is None and realized_win is None:
        return None
    if realized_win is None or n == 0:
        return hist_win
    if hist_win is None:
        return realized_win
    return (PRIOR_STRENGTH * hist_win + n * realized_win) / (PRIOR_STRENGTH + n)


def posterior_table(cred: float = 0.80) -> list:
    """DISPLAY ONLY (user 2026-11-14 'daamate'): the Beta posterior behind calibrate()'s blend, with a credible interval,
    so 0.50 on 3 trades no longer looks like 0.50 on 200. Prior = Beta(S·h, S·(1−h)) with S = PRIOR_STRENGTH and h = the
    edge's historical win — its mean equals _posterior_win() exactly. An edge with no historical win gets NO prior in
    calibrate() (it uses the raw realized win); the interval is then drawn from a flat Beta(1, 1) and `prior` is False.
    Changes nothing: calibrate() still decides on the posterior mean."""
    from scipy.stats import beta as _beta
    realized = outcome_stats()
    lo_q, hi_q = (1 - cred) / 2, 1 - (1 - cred) / 2
    rows = []
    for e in registry.live_edges():
        r = realized.get(e["id"])
        if not r or not r.get("n"):
            continue
        n = r["n"]
        wins = round((r.get("realized_win") or 0) * n)
        w = (e.get("stats") or {}).get("win")
        h = w / 100 if w else None
        if h is not None:
            a, b = PRIOR_STRENGTH * h + wins, PRIOR_STRENGTH * (1 - h) + (n - wins)
        else:
            a, b = 1 + wins, 1 + (n - wins)
        post = _posterior_win(h, r.get("realized_win"), n)
        lo, hi = float(_beta.ppf(lo_q, a, b)), float(_beta.ppf(hi_q, a, b))
        # where the interval sits vs calibrate()'s thresholds; below its minimum trade counts the rule cannot act at all
        zone = ("few" if n < 8 else "demote" if hi < DEMOTE_WIN
                else "promote" if (lo >= PROMOTE_WIN and n >= 12) else "unclear")
        rows.append({"edge": e["id"], "title": e.get("title"), "tier": e.get("tier"), "n": n, "wins": wins,
                     "hist_win": h, "realized_win": r.get("realized_win"), "posterior": round(post, 3),
                     "lo": round(lo, 3), "hi": round(hi, 3), "cred": cred, "prior": h is not None, "zone": zone,
                     "demote_n": 8, "promote_n": 12})
    return sorted(rows, key=lambda x: -x["n"])


@_rl_logged("learn.calibrate")
def calibrate(apply: bool = False, date: str | None = None) -> dict:
    """The learning step. For each live edge blend historical + realized, decide tier changes,
    and (apply=True) write them to the registry + append lessons to the brain's memory.
    Returns the proposed/applied changes. Pure dry-run by default."""
    if date is None:
        from datetime import date as _d
        date = _d.today().isoformat()
    realized = outcome_stats()
    changes = []
    for e in registry.live_edges():
        eid = e["id"]
        hist_win = (e.get("stats", {}).get("win") or 0) / 100 if e.get("stats", {}).get("win") else None
        r = realized.get(eid, {})
        n, rwin = r.get("n", 0), r.get("realized_win")
        post = _posterior_win(hist_win, rwin, n)
        tier = e.get("tier")
        proposal = None
        if n >= 8 and post is not None and post < DEMOTE_WIN and tier in TIER_DOWN:
            proposal = {"action": "demote", "from": tier, "to": TIER_DOWN[tier],
                        "why": f"posterior win {post:.0%} < {DEMOTE_WIN:.0%} over {n} real trades"}
        elif n >= 12 and post is not None and post >= PROMOTE_WIN and tier in TIER_UP:
            proposal = {"action": "promote", "from": tier, "to": TIER_UP[tier],
                        "why": f"posterior win {post:.0%} >= {PROMOTE_WIN:.0%} over {n} real trades"}
        if proposal:
            proposal.update({"edge": eid, "n": n, "hist_win": hist_win,
                             "realized_win": rwin, "posterior_win": round(post, 3)})
            changes.append(proposal)
            if apply and proposal["action"] == "promote":
                # 2026-11-01 (user "promotion only with my ✅"): a promotion INCREASES risk → it becomes a proposal in the
                # Brain panel (brain/loopclose.py); demotions still apply automatically (they only reduce risk)
                from .loopclose import queue_proposal
                queue_proposal({"id": f"promote_{eid}", "kind": "tier_promote", "setup": eid, "from": tier, "to": proposal["to"],
                                "mult": None, "source": "calibrate",
                                "ka": f"⬆️ {e.get('title') or eid}: საკუთარ {n} ტრეიდზე win {post:.0%} — დავაწინაუროთ {tier} → {proposal['to']} (სრული ზომა)?",
                                "evidence": proposal["why"] + f" · ისტორიული win {hist_win} · რეალური {rwin}"})
                proposal["action"] = "promote (proposed — waits for the user's ✅)"
                _log_append({"date": date, "kind": "calibration", "edge": eid, "observation": proposal["why"],
                             "action": f"promotion {tier}->{TIER_UP[tier]} proposed to the user"})
            elif apply:
                registry.register({"id": eid, "tier": proposal["to"],
                                   "status": "retired" if proposal["to"] == "retired" else "live"})
                _log_append({"date": date, "kind": "calibration", "edge": eid,
                             "observation": proposal["why"], "action": f"{proposal['action']} {proposal['from']}->{proposal['to']}"})
    if not changes:
        summary = "no tier changes" + (" (no closed trades yet — outcome learning idle)"
                                       if not realized else "")
    else:
        summary = f"{len(changes)} change(s) {'applied' if apply else 'proposed'}"
    if apply:
        _log_append({"date": date, "kind": "calibrate_run", "observation": summary,
                     "n_closed": len(journal._load()['closed'])})
    return {"applied": apply, "summary": summary, "realized": realized, "changes": changes}


@_rl_logged("learn.revalidate")
def revalidate(apply: bool = False, date: str | None = None, months: int = 64,
               trail_months: int = 12, settle_days: int = 90, min_days: int = 20) -> dict:
    """DATA-learning: re-path-sim every live edge and compare its TRAILING 12 months with its OWN
    full history, both day-clustered (mean of per-entry-day mean returns — a mass-fire day counts
    once, feedback-day-clustered-accounting).

    Rewritten 2026-10-26 (ROUTINE_BACKLOG "revalidate() cannot flag decay"): the old version compared
    calendar 2025-26 medians with history; 2025 was strong, so 64 weekly runs all said "healthy", and
    it ran a full edge_replay (+ control run) per edge, which outgrew the 1800 s curl limit. Now one
    cached frame + one _pathsim per edge (edge_replay's book exit: trail, ATR×12, 60 bars).

    Right-edge censoring: trades entered in the last `settle_days` calendar days are still open (their
    60-bar exit hasn't happened), so both windows end at as_of − settle_days; trailing = the
    `trail_months` before that cut, history = everything before the cut (trailing included).

    Verdict (flag only — tiers are NOT changed here; a demotion is the user's call):
      weakened  history > +0.3 % and ≥ `min_days` trailing days and (trailing < 0 or trailing < 40 % of history)
      thin      fewer than `min_days` distinct trailing days
      ok        otherwise
    apply=True records trailing stats on the finding + logs lessons to learning.json.
    Reads market data + brain files only. The sealed per-setup detector is brain/drift.py."""
    import pandas as pd
    if date is None:
        from datetime import date as _d
        date = _d.today().isoformat()
    try:
        import edge_replay as er
        grp, as_of = er._frame(int(months), 3_000_000)
    except Exception as e:
        return {"error": f"edge_replay frame failed: {e}", "edges": []}
    cut = pd.Timestamp(as_of) - pd.Timedelta(days=settle_days)
    t0 = cut - pd.DateOffset(months=trail_months)

    def _daymean(tr):
        if not len(tr):
            return pd.Series(dtype=float)
        return (tr["ret"] * 100).groupby(tr["d"]).mean()

    changes = []
    for e in registry.live_edges():
        col = e.get("col")
        if not col:
            continue
        try:
            tr = er._pathsim(grp, col, "trail", 0.10, 0.25, 0.25, 60, atr_k=12.0)
        except Exception:
            continue
        if not len(tr):
            continue
        tr["d"] = pd.to_datetime(tr["date_in"])
        tr = tr[tr["d"] <= cut]
        hist = _daymean(tr)
        trail = hist[hist.index > t0]
        if not len(hist):
            continue
        h, t = float(hist.mean()), (float(trail.mean()) if len(trail) else None)
        rec = {"edge": e["id"], "tier": e.get("tier"),
               "hist_daymean": round(h, 2), "hist_days": int(len(hist)),
               "trail_daymean": (round(t, 2) if t is not None else None), "trail_days": int(len(trail)),
               "window": f"{t0.date()}..{cut.date()}"}
        if len(trail) < min_days:
            rec["verdict"] = "thin"
        elif h > 0.3 and (t < 0 or t < 0.4 * h):
            rec["verdict"] = "weakened"
            rec["why"] = ("trailing negative" if t < 0 else "trailing < 40 % of history")
            if apply:
                registry.register({"id": e["id"], "stats": {**e.get("stats", {}),
                                   "trail_daymean": rec["trail_daymean"], "trail_days": rec["trail_days"],
                                   "trail_window": rec["window"]}})
                _log_append({"date": date, "kind": "data_weakened", "edge": e["id"],
                             "observation": f"trailing {rec['window']} day-mean {t:+.2f} ({len(trail)} d) "
                                            f"vs history {h:+.2f} ({len(hist)} d) — {rec['why']}",
                             "action": "flag (kept tier), trailing stats recorded"})
        else:
            rec["verdict"] = "ok"
        changes.append(rec)
    flagged = [c for c in changes if c["verdict"] == "weakened"]
    thin = sum(1 for c in changes if c["verdict"] == "thin")
    summary = (f"{len(flagged)} weakened, {thin} thin, of {len(changes)} live edges "
               f"(trailing {t0.date()}..{cut.date()} vs own history, day-clustered)")
    if apply:
        _log_append({"date": date, "kind": "revalidate_run", "observation": summary})
    return {"applied": apply, "as_of": as_of, "summary": summary, "edges": changes}


if __name__ == "__main__":
    print("── outcome calibrate ──"); print(json.dumps(calibrate(apply=False), indent=2))
    print("── data revalidate ──");  print(json.dumps(revalidate(apply=False), indent=2))
