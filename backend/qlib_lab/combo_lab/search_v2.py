"""
search_v2.py — Combo Lab P&L search rebuilt after the 2026-10-23 audit (see __init__.py).

What changed against enumerate_greedy.run_greedy:
  - The beam is ranked and grown on TRAIN only (day-clustered lower bound, edge − 1·se). OOS is not looked at
    until the search is over; it is read ONCE for every combo that ever sat in a beam, and Bonferroni K is that
    count.
  - One row per ticker-day (bars carries the same name once per universe: 9.2M rows, 5.56M ticker-days).
    The 'index' universe (ETFs / indices) is dropped.
  - Entry open[t+1] + 15 bp, exit close[t+h] (no close-entry lookahead), clipped by caps_for(h) as before.
  - Excess = clipped return minus the same date × ATR%-quintile mean (the asymmetric clip rewards volatility by
    itself, so the baseline must be ATR-matched).
  - Statistics on per-day means (mean of per-day mean excess), Newey-West se with lag h over the fired-day
    sequence; ≥ 30 distinct days in TRAIN, ≥ 20 in OOS; the best single day may carry ≤ 25 % of the summed excess.
  - The Russell reconstitution day (last Friday of June) is excluded: vol_Nx atoms fire on it market-wide.
  - Train ends h sessions before OOS starts (embargo). A FRESH window after the old OOS end is reported, not gated.

Writes combo_catalog_v2 in the journal DB only with persist=True; the old combo_catalog_pnl is left untouched.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import math
import time

import numpy as np

from ai_journal.db import get_analytics_conn, get_journal_conn, ensure_schema
from .enumerate import ATOMS, _is_redundant
from .backtest_pnl import caps_for

log = logging.getLogger(__name__)

TRAIN_PERIOD = ("2021-06-01", "2024-12-31")
OOS_PERIOD   = ("2025-01-01", "2026-06-04")       # the old OOS window, read once
FRESH_START  = "2026-06-05"                       # never seen by any earlier Combo Lab run; report-only
COST         = 0.0015
N_MIN_TRAIN, N_MIN_OOS = 200, 50
D_MIN_TRAIN, D_MIN_OOS = 30, 20
MAX_DAY_SHARE = 0.25
BEAM, DEPTH_MAX = 40, 5
OOS_LIFT_RATIO = 0.5
ALPHA = 0.05
# Sealed book-exit checks of v2 survivors (entry open[t+1], 15 % stop, ATR×12 trail, 60 bars, ATR-matched control).
# A survivor that failed keeps its row but is stored as 'book_fail'.
BOOK_CHECKED = {
    "blue,cci0r,phase_D": ("FAIL", -0.68, "research_out/combo_v2_book_v1 seal 68fca3a74450e26c: VERIFY −1.32, 2026 −3.94, placebo pct 0.16"),
}
PRIORITY = "CASE universe WHEN 'sp500' THEN 0 WHEN 'nasdaq' THEN 1 ELSE 2 END"


def russell_recon_days(y0: int = 2021, y1: int = 2026) -> list[dt.date]:
    out = []
    for y in range(y0, y1 + 1):
        d = dt.date(y, 6, 30)
        while d.weekday() != 4:
            d -= dt.timedelta(days=1)
        out.append(d)
    return out


def _combo_id(names) -> str:
    return hashlib.md5("&".join(sorted(names)).encode()).hexdigest()[:12]


class Frame:
    """Deduplicated ticker-days with the atom flags, the clipped return and the ATR-matched excess."""

    def __init__(self, h: int):
        self.h = h
        s, t = caps_for(h)
        atoms = list(ATOMS)
        flags = ", ".join(f"coalesce(({ATOMS[a]}), false) AS a{i}" for i, a in enumerate(atoms))
        recon = ", ".join(f"DATE '{d}'" for d in russell_recon_days())
        sql = f"""
        WITH d AS (
            SELECT ticker, date, open, close, atr_14, {flags}
            FROM bars WHERE universe <> 'index'
            QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {PRIORITY}) = 1
        ), e AS (
            SELECT *, lead(open) OVER w AS o1, lead(close, {h}) OVER w AS ch, lead(date, {h}) OVER w AS dh
            FROM d WINDOW w AS (PARTITION BY ticker ORDER BY date)
        )
        SELECT date, close, atr_14 / nullif(close, 0) AS atrp,
               ch / o1 - 1 - {COST} AS ret, {", ".join(f"a{i}" for i in range(len(atoms)))}
        FROM e
        WHERE o1 > 0 AND ch > 0 AND close >= 1 AND atr_14 > 0
          AND dh - date <= {int(h * 1.6) + 5}
          AND ch / o1 - 1 BETWEEN -0.9 AND 5
          AND date NOT IN ({recon})
        """
        a = get_analytics_conn()
        try:
            df = a.execute(sql).df()
        finally:
            a.close()
        df = df.sort_values("date", kind="stable").reset_index(drop=True)
        self.atoms = atoms
        self.flags = {n: df[f"a{i}"].to_numpy(bool) for i, n in enumerate(atoms)}
        self.date = df["date"].to_numpy("datetime64[D]")
        self.close = df["close"].to_numpy(float)
        ret = np.clip(df["ret"].to_numpy(float) * 100, -s, t)
        udates, self.day = np.unique(self.date, return_inverse=True)
        self.udates = udates
        atrp = df["atrp"].to_numpy(float)
        # ATR% quintile within each date
        q = np.zeros(len(df), np.int64)
        order = np.lexsort((atrp, self.day))
        starts = np.r_[0, np.flatnonzero(np.diff(self.day[order])) + 1]
        counts = np.diff(np.r_[starts, len(order)])
        rank = np.arange(len(order)) - np.repeat(starts, counts)
        q[order] = np.minimum(4, (rank * 5) // np.repeat(counts, counts))
        g = self.day * 5 + q
        gm = np.bincount(g, ret) / np.maximum(1, np.bincount(g))
        self.x = ret - gm[g]
        self.ret = ret
        self.n_rows = len(df)

    def period(self, start: str, end: str | None = None) -> np.ndarray:
        m = self.date >= np.datetime64(start)
        if end:
            m &= self.date <= np.datetime64(end)
        return m

    def mask(self, names) -> np.ndarray:
        m = self.flags[names[0]].copy()
        for n in names[1:]:
            m &= self.flags[n]
        return m

    def stats(self, m: np.ndarray) -> dict:
        idx = np.flatnonzero(m)
        n = len(idx)
        if n == 0:
            return {"n": 0, "days": 0}
        day = self.day[idx]
        dsum = np.bincount(day, self.x[idx])
        dcnt = np.bincount(day)
        fired = dcnt > 0
        means = dsum[fired] / dcnt[fired]
        D = len(means)
        edge = float(means.mean())
        se = _nw_se(means, self.h)
        tot = float(dsum[fired].sum())
        share = float(dsum[fired].max() / tot) if tot > 0 else float("inf")
        return {"n": n, "days": D, "edge": edge, "se": se,
                "t": edge / se if se > 0 else 0.0,
                "best_day_share": share,
                "best_day": str(self.udates[np.flatnonzero(fired)[np.argmax(dsum[fired])]]),
                "trade_mean_excess": float(self.x[idx].mean()),
                "avg_clip": float(self.ret[idx].mean()),
                "win": float((self.ret[idx] > 0).mean())}


def _nw_se(v: np.ndarray, lag: int) -> float:
    D = len(v)
    if D < 3:
        return float("inf")
    e = v - v.mean()
    s = float(e @ e) / D
    for k in range(1, min(lag, D - 1) + 1):
        s += 2 * (1 - k / (lag + 1)) * float(e[k:] @ e[:-k]) / D
    return math.sqrt(max(s, 1e-12) / D)


def _p_one_sided(t: float) -> float:
    return 0.5 * math.erfc(t / math.sqrt(2))


def _train_reasons(st: dict) -> list[str]:
    r = []
    if st["n"] < N_MIN_TRAIN: r.append(f"n {st['n']} < {N_MIN_TRAIN}")
    if st["days"] < D_MIN_TRAIN: r.append(f"days {st['days']} < {D_MIN_TRAIN}")
    if st["n"] and st["edge"] <= 0: r.append("train edge ≤ 0")
    if st["n"] and st["best_day_share"] > MAX_DAY_SHARE: r.append(f"best day {st['best_day_share']:.0%} > 25%")
    return r


def run(h: int = 10, beam: int = BEAM, depth_max: int = DEPTH_MAX, persist: bool = False) -> dict:
    t0 = time.time()
    F = Frame(h)
    log.info("frame h=%d: %d ticker-days, %d dates (%.0fs)", h, F.n_rows, len(F.udates), time.time() - t0)
    # embargo: train ends h sessions before the OOS start
    oos0 = np.datetime64(OOS_PERIOD[0])
    pos = int(np.searchsorted(F.udates, oos0))
    train_end = str(F.udates[max(0, pos - h - 1)])
    P_tr = F.period(TRAIN_PERIOD[0], min(TRAIN_PERIOD[1], train_end))
    P_oos = F.period(*OOS_PERIOD)
    P_fr = F.period(FRESH_START)

    atoms = F.atoms
    explored: dict[str, dict] = {}
    beam_ids: list[str] = []
    level = [(a,) for a in atoms]
    for depth in range(1, depth_max + 1):
        ok = []
        for names in level:
            cid = _combo_id(names)
            if cid in explored:
                continue
            m = F.mask(names)
            st = F.stats(m & P_tr)
            rs = _train_reasons(st)
            rec = {"combo_id": cid, "predicates": tuple(sorted(names)), "size": len(names),
                   "train": st, "train_reasons": rs}
            explored[cid] = rec
            if not rs:
                ok.append((st["edge"] - st["se"], rec))
        ok.sort(key=lambda z: -z[0])
        top = [r for _, r in ok[:beam]]
        beam_ids += [r["combo_id"] for r in top]
        log.info("depth %d: %d evaluated, %d pass train gates, beam %d (best LCB %.3f)",
                 depth, len(level), len(ok), len(top), ok[0][0] if ok else float("nan"))
        if depth == depth_max or not top:
            break
        nxt = {}
        for p in top:
            ps = set(p["predicates"])
            for a in atoms:
                if a in ps:
                    continue
                nn = tuple(sorted(ps | {a}))
                if _is_redundant(nn):
                    continue
                nxt.setdefault(_combo_id(nn), nn)
        level = list(nxt.values())

    # ── OOS: read once, for every beam member ──
    finals = [explored[c] for c in dict.fromkeys(beam_ids)]
    K = len(finals)
    for r in finals:
        m = F.mask(r["predicates"])
        o = F.stats(m & P_oos)
        r["oos"] = o
        r["fresh"] = F.stats(m & P_fr)
        te = r["train"]["edge"]
        reasons = []
        if o["n"] < N_MIN_OOS: reasons.append(f"oos n {o['n']} < {N_MIN_OOS}")
        if o["days"] < D_MIN_OOS: reasons.append(f"oos days {o['days']} < {D_MIN_OOS}")
        if o["n"]:
            p = _p_one_sided(o["t"]); r["p"] = p; r["p_bonf"] = min(1.0, p * K)
            if o["edge"] <= 0: reasons.append("oos edge ≤ 0")
            elif o["edge"] < OOS_LIFT_RATIO * te: reasons.append(f"oos edge {o['edge']:+.2f} < half of train {te:+.2f}")
            if r["p_bonf"] >= ALPHA: reasons.append(f"bonferroni p {r['p_bonf']:.2g} (K={K})")
            if o["best_day_share"] > MAX_DAY_SHARE: reasons.append(f"oos best day {o['best_day_share']:.0%}")
        r["status"] = "passed" if not reasons else "rejected"
        r["reason"] = "ok" if not reasons else "; ".join(reasons)
        if r["status"] == "passed":
            r["oos_by_price"] = {lab: F.stats(m & P_oos & (F.close >= lo) & (F.close < hi))
                                 for lab, lo, hi in (("$1-5", 1, 5), ("$5-21", 5, 21), ("$21-89", 21, 89), ("$89+", 89, 1e9))}

    passed = [r for r in finals if r["status"] == "passed"]
    if persist:
        _persist(finals, h, K)
    return {"h": h, "rows": F.n_rows, "train_end": train_end, "explored": len(explored), "K": K,
            "passed": len(passed), "finals": finals, "secs": round(time.time() - t0, 1)}


_SCHEMA = """CREATE TABLE IF NOT EXISTS combo_catalog_v2 (
    combo_id VARCHAR, predicates VARCHAR, size INTEGER, horizon INTEGER,
    n_train BIGINT, days_train INTEGER, train_edge DOUBLE, train_se DOUBLE,
    n_oos BIGINT, days_oos INTEGER, oos_edge DOUBLE, oos_se DOUBLE, oos_best_day_share DOUBLE,
    p_value DOUBLE, bonferroni_p DOUBLE, k_tests INTEGER,
    n_fresh BIGINT, days_fresh INTEGER, fresh_edge DOUBLE,
    status VARCHAR, reason VARCHAR, discovered_at TIMESTAMP,
    PRIMARY KEY (combo_id, horizon))"""


def _persist(finals: list[dict], h: int, K: int):
    ensure_schema()
    j = get_journal_conn()
    try:
        j.execute(_SCHEMA)
        j.execute("DELETE FROM combo_catalog_v2 WHERE horizon = ?", [h])
        for r in finals:
            t, o, f = r["train"], r["oos"], r["fresh"]
            bc = BOOK_CHECKED.get(",".join(r["predicates"]))
            if bc and r["status"] == "passed" and bc[0] != "PASS":
                r["status"] = "book_fail"
                r["reason"] = f"book exit {bc[0]}: adj {bc[1]:+.2f} % ({bc[2]})"
            j.execute("INSERT INTO combo_catalog_v2 VALUES (?,?,?,?, ?,?,?,?, ?,?,?,?,?, ?,?,?, ?,?,?, ?,?, current_timestamp)",
                      [r["combo_id"], ",".join(r["predicates"]), r["size"], h,
                       t["n"], t["days"], t["edge"], t["se"],
                       o["n"], o.get("days", 0), o.get("edge"), o.get("se"), o.get("best_day_share"),
                       r.get("p"), r.get("p_bonf"), K,
                       f["n"], f.get("days", 0), f.get("edge"),
                       r["status"], r["reason"]])
        j.commit()
    finally:
        j.close()


if __name__ == "__main__":
    import sys
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    h = int(sys.argv[1]) if len(sys.argv) > 1 else 10
    res = run(h, persist="--persist" in sys.argv)
    out = sys.argv[sys.argv.index("--out") + 1] if "--out" in sys.argv else None
    if out:
        with open(out, "w") as fh:
            json.dump(res, fh, default=str, indent=1)
    print(f"h={h} rows={res['rows']} train_end={res['train_end']} explored={res['explored']} K={res['K']} "
          f"passed={res['passed']} ({res['secs']}s)")
    for r in sorted(res["finals"], key=lambda r: -(r["oos"].get("edge") or -9))[:25]:
        t, o, f = r["train"], r["oos"], r["fresh"]
        print(f"[{r['size']}] {','.join(r['predicates'])[:60]:62} tr {t['edge']:+.2f}±{t['se']:.2f} d{t['days']:>4} | "
              f"oos {o.get('edge', 0):+.2f}±{o.get('se', 0):.2f} d{o.get('days', 0):>4} n{o['n']:>5} "
              f"| fresh {f.get('edge', 0):+.2f} d{f.get('days', 0):>3} | {r['status']}: {r['reason'][:60]}")
