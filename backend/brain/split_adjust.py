"""brain/split_adjust.py — keep paper positions and pending orders on the SAME price basis as the 1D store across splits.

Why (SPLIT_SEAM_AUDIT_1D, 2026-11-26): the 1D store is now rebased in place when a split appears (studio/split_rebase.py,
logged in `split_rebase_log`). A position or order written before that rebase still carries entry / stop / target / below on
the OLD basis, and every walk (live._auto_close, pending.check_fills, shadow) compares those numbers with rebased bars — a
4:1 split would read as a −75 % gap through the stop, a 1:10 reverse split as a ten-bagger.

Rule — self-checking, so it is idempotent and needs no bookkeeping of when a record was written:
  for a ticker that has rebase-log entries, compare the record's REFERENCE price with the stored bar of its reference date
  (positions: entry vs the bar of `opened`; orders: below vs the bar of `fire_date`). If dividing by the product f of the
  logged factors whose seam is AFTER that date brings the price back next to the bar (and leaving it does not), the record is
  on the old basis: every price field ÷ f, shares × f, and the step is noted in rec["split_adj"].
raw_seam() is the second guard for a seam the store has NOT rebased yet: a walk must not book an exit on that bar.
"""
from __future__ import annotations
import math

PRICE_KEYS = ("entry", "stop", "target", "peak", "below", "struct_stop", "planned_entry", "last")
SHARE_KEYS = ("shares",)
SPLIT_FACTORS = (2, 3, 4, 5, 8, 10, 20)


def rebase_log(con) -> dict:
    """{ticker: [(seam_date, factor), ...]} from the 1D store; {} when the table does not exist yet."""
    try:
        rows = con.execute("SELECT ticker, CAST(seam_date AS VARCHAR), factor FROM split_rebase_log").fetchall()
    except Exception:
        return {}
    out: dict = {}
    for t, d, f in rows:
        out.setdefault(t, []).append((str(d)[:10], float(f)))
    return out


def _bar(con, ticker: str, d: str):
    r = con.execute("SELECT any_value(low), any_value(high), any_value(close) FROM bars WHERE ticker = ? "
                    "AND substr(CAST(date AS VARCHAR),1,10) = ? GROUP BY date", [ticker, str(d)[:10]]).fetchone()
    return r if r and r[2] else None


def _dist(v: float, bar) -> float:
    """log-distance of a price from a bar's [low, high] range (0 inside it)."""
    lo, hi = float(bar[0] or bar[2]), float(bar[1] or bar[2])
    if v <= 0:
        return 9.0
    if lo <= v <= hi:
        return 0.0
    return abs(math.log(v / (lo if v < lo else hi)))


def adjust(rec: dict, con, logmap: dict, ref_key: str, date_key: str) -> bool:
    """Rebase one record in place when it is on an older basis than the store. Returns True when it changed."""
    ents = logmap.get(rec.get("ticker"))
    d0 = str(rec.get(date_key) or "")[:10]
    try:
        v = float(rec.get(ref_key) or 0)
    except (TypeError, ValueError):
        return False
    if not ents or not d0 or v <= 0:
        return False
    later = [(s, f) for s, f in ents if s > d0]
    if not later:
        return False
    f = 1.0
    for _, x in later:
        f *= x
    bar = _bar(con, rec["ticker"], d0)
    if bar is None:
        return False
    d_old, d_new = _dist(v, bar), _dist(v / f, bar)
    if not (d_new + 0.05 < d_old and d_old > math.log(1.15)):
        return False                                      # already on the store's basis (or not decidable): leave it
    for k in PRICE_KEYS:
        if isinstance(rec.get(k), (int, float)) and rec[k]:
            rec[k] = round(float(rec[k]) / f, 6)
    for k in SHARE_KEYS:
        if isinstance(rec.get(k), (int, float)) and rec[k]:
            rec[k] = round(float(rec[k]) * f, 6)
    rec.setdefault("split_adj", []).append({"factor": f, "seams": [s for s, _ in later], "ref": ref_key, "ref_date": d0})
    return True


def adjust_positions(recs: list, con, logmap: dict | None = None) -> int:
    logmap = rebase_log(con) if logmap is None else logmap
    return sum(adjust(r, con, logmap, "entry", "opened") for r in recs)


def adjust_orders(recs: list, con, logmap: dict | None = None) -> int:
    logmap = rebase_log(con) if logmap is None else logmap
    return sum(adjust(r, con, logmap, "below", "fire_date") for r in recs)


def raw_seam(prev_close, op) -> bool:
    """an UNREBASED split step between two stored bars: |gap| ≥ 1.8× and within 4 % of a split factor (or its inverse)."""
    try:
        pc, o = float(prev_close), float(op)
    except (TypeError, ValueError):
        return False
    if not (pc > 0 and o > 0):
        return False
    r = pc / o
    if abs(math.log(r)) < math.log(1.8):
        return False
    return any(abs(r / ff - 1) < 0.04 for k in SPLIT_FACTORS for ff in (k, 1 / k))
