"""brain/shadow.py — 📙 SHADOW: the observation book (2026-11-02, user: "ещё один журнал, где независимо от слотов или
денег он просто добавлял остальные тикеры, которые он выбрал, наблюдал за ними и изучал").

What it answers. STRICT can hold 10 names; on a normal day ~430 fires pass the gates and ~427 are "ranked below the free
order slots". Their outcome was never recorded, so the Brain could not learn whether its gates, its setups or its slot
order are worth anything (BRAIN_ACCOUNT_WATERFALL: the edge sits on mass-fire days a 10-slot book cannot capture).
This book takes EVERY candidate the Brain selected, with no slot / cash / sector limit, and follows it with the same
mechanics as STRICT, so the only difference is "unlimited room".

  📙 passed   every fire that passed all gates (STRICT's eligible pool — allocated AND not allocated, and fires on tickers
             STRICT already holds: decided by the same spine, stage "held", never ordered in STRICT)
  📙 vetoed   control: fires a gate rejected (stage "gate"), same entry/exit — do the gates remove the losers?

Mechanics = STRICT under policy "book_equal" (brain/pending.py + live.auto_close):
  entry   pullback order under the fire bar's low; within 5 bars after the fire a bar that undercuts it and closes green
          fills at that close; a reclaim closing at/below the structural stop = plan invalidated, no trade
  exit    hard stop entry × 0.85 (stop-first, gap fills at the open) · ATR trail clip(12 × ATR14%, 15 %, 60 %) from the
          peak · 60-bar time stop
  size    a fixed $1,000 notional per trade — P&L is just the return; there is no account, so no slot ever binds
  one live order / position per ticker; one fire event (ticker | edge | fire_date) is acted on once

Paper only, no broker, no questions raised, no learning-log lessons (it observes; it does not teach the live book).
Files: brain/shadow/{pending,open}.json + closed.jsonl + expired.jsonl (append-only); report reports/brain_daily/shadow.json.
Read it on DAYS (day-clustered), never on trade count — one mass-fire day can be 400 trades.

🧩 LS ≤ 10 — REPORT-ONLY flag (2026-11-03, user "ki, shadow-shi report-only gaakete"). LS_VETO_V1 (seal 1a7064976760f12e):
the bottom LS decile was −1.5 pp out of model on 2024-26 (FORWARD_CANDIDATE, forward read ≥ 2027-04-01). Every order carries
the 🧩LS / 🧩LSG percentile of its fire bar (ls_pct / lsg_pct; looked up in data/layer_score_hist.parquet, which is scored the
next morning, so a 18:35 order is stamped on a later run). Nothing is vetoed — the report splits ✅ passed into LS ≤ 10 vs > 10.

CLI (from backend/):  .venv/bin/python -m brain.shadow status      → print the report
                      .venv/bin/python -m brain.shadow maintain    → closes + fills only (catch-up run, no new orders)
Fed by live._auto_take(apply=True) at 18:35, right after STRICT queued its orders.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sys
from collections import defaultdict

_DIR = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.dirname(os.path.dirname(_DIR))
SDIR = os.path.join(_DIR, "shadow")
P_PENDING = os.path.join(SDIR, "pending.json")
P_OPEN = os.path.join(SDIR, "open.json")
P_CLOSED = os.path.join(SDIR, "closed.jsonl")
P_EXPIRED = os.path.join(SDIR, "expired.jsonl")
P_META = os.path.join(SDIR, "meta.json")
REPORT = os.path.join(_ROOT, "reports", "brain_daily", "shadow.json")
LS_HIST = os.path.join(_ROOT, "data", "layer_score_hist.parquet")
LS_VETO = 10                       # 🧩LS percentile ≤ this = flagged (report-only, LS_VETO_V1)

NOTIONAL = 1000.0
EXPIRE_BARS = 5                    # = pending.EXPIRE_BARS
HARD_STOP = 0.15                   # = policy.HARD_STOP
ATR_K, TRAIL_MIN, TRAIL_MAX = 12.0, 0.15, 0.60
MAXHOLD = 60


# ───────────────────────────── storage ─────────────────────────────
def _jload(p, default):
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return default


def _jsave(p, obj):
    os.makedirs(SDIR, exist_ok=True)
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, ensure_ascii=False, default=str)
    os.replace(tmp, p)


def _lines(p) -> list:
    out = []
    try:
        with open(p) as f:
            for ln in f:
                ln = ln.strip()
                if ln:
                    out.append(json.loads(ln))
    except FileNotFoundError:
        pass
    return out


def _append(p, rows):
    if not rows:
        return
    os.makedirs(SDIR, exist_ok=True)
    with open(p, "a") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False, default=str) + "\n")


def _eid(o) -> str:
    return f"{o.get('ticker')}|{o.get('edge')}|{str(o.get('fire_date') or '')[:10]}"


# ───────────────────────────── bars ─────────────────────────────
def _bars(con, after: dict) -> dict:
    """{ticker: [(date, open, high, low, close, atr14), ...]} for the bars strictly after after[ticker], one row per date
    (multi-universe tickers store each bar once per universe — GROUP BY date, like pending / auto_close)."""
    if not after:
        return {}
    import pandas as pd
    req = pd.DataFrame({"tk": list(after), "d0": [str(v)[:10] for v in after.values()]})
    con.register("shadow_req", req)
    try:
        rows = con.execute(
            "SELECT b.ticker, substr(CAST(b.date AS VARCHAR),1,10) d, any_value(b.open), any_value(b.high), "
            "any_value(b.low), any_value(b.close), any_value(b.atr_14) FROM bars b JOIN shadow_req r ON b.ticker = r.tk "
            "WHERE substr(CAST(b.date AS VARCHAR),1,10) > r.d0 GROUP BY b.ticker, b.date ORDER BY b.ticker, b.date").fetchall()
    finally:
        con.unregister("shadow_req")
    out = defaultdict(list)
    for tk, d, o, h, l, c, a in rows:
        if c is None or l is None or h is None:
            continue
        out[tk].append((d, float(o if o is not None else c), float(h), float(l), float(c), float(a) if a else None))
    return out


# ───────────────────────────── the daily pass ─────────────────────────────
def _spy(con) -> dict:
    """{session: SPY close} — every trade is also read against SPY over the same days (user 2026-11-02)."""
    try:
        return {d: float(c) for d, c in con.execute(
            "SELECT substr(CAST(date AS VARCHAR),1,10), any_value(close) FROM bars WHERE ticker='SPY' GROUP BY date").fetchall()}
    except Exception:
        return {}


def _vs_spy(spy: dict, d0: str, d1: str, ret_pct: float):
    a, b = spy.get(str(d0)[:10]), spy.get(str(d1)[:10])
    if not (a and b):
        return None, None
    r = (b / a - 1) * 100
    return round(r, 3), round(ret_pct - r, 3)


def _raw_seam_last(bs: list, entry: float) -> bool:
    try:
        from .split_adjust import raw_seam
        return raw_seam(bs[-2][4] if len(bs) > 1 else entry, bs[-1][1])
    except Exception:
        return False


def _close_pass(con, positions: list, today: str, spy: dict | None = None) -> tuple:
    spy = spy or {}
    bars = _bars(con, {p["ticker"]: p["opened"] for p in positions})
    kept, closed = [], []
    for p in positions:
        entry, stop, trail = p["entry"], p["stop"], p["trail"]
        peak, low_min, ex = entry, entry, None
        bs = bars.get(p["ticker"], [])
        if bs and len(bs) and _raw_seam_last(bs, entry):                 # 🧬 unrebased split step on the newest bar: hold one night
            bs = bs[:-1]
        for i, (d, op, hi, lo, cl, _) in enumerate(bs):
            if lo <= stop:                                         # hard stop first; a gap through it fills at the open
                ex = (round(min(stop, op), 4), "hard stop" + (" (gap)" if op < stop else ""), d, i + 1); low_min = min(low_min, lo); break
            peak = max(peak, hi); low_min = min(low_min, lo)
            ts = peak * (1 - trail)
            if lo <= ts:
                ex = (round(min(ts, op), 4), f"trail-{trail * 100:.0f}%" + (" (gap)" if op < ts else ""), d, i + 1); break
            if i + 1 >= MAXHOLD:
                ex = (cl, "60-bar time", d, i + 1); break
        if ex is None:
            last = bs[-1][4] if bs else entry
            ld = bs[-1][0] if bs else p["opened"]
            u = round((last / entry - 1) * 100, 3)
            sr, ex = _vs_spy(spy, p["opened"], ld, u)
            kept.append({**p, "last": last, "last_date": ld, "bars_held": len(bs),
                         "peak": round(peak, 4), "unrealized_pct": u, "spy_pct": sr, "unrealized_vs_spy": ex})
            continue
        px, why, d, n = ex
        r = (px / entry - 1) * 100
        rec = {k: v for k, v in p.items() if k not in ("last", "last_date", "unrealized_pct", "spy_pct", "unrealized_vs_spy")}
        rec.update(exit=px, closed=d, reason=why, bars_held=n, ret_pct=round(r, 3), pnl=round(NOTIONAL * r / 100, 2),
                   mfe_pct=round((peak / entry - 1) * 100, 3), mae_pct=round((low_min / entry - 1) * 100, 3), logged=today)
        rec["spy_ret_pct"], rec["excess_pct"] = _vs_spy(spy, p["opened"], d, r)   # SPY close-to-close over the same days
        closed.append(rec)
    return kept, closed


def _fill_pass(con, orders: list, held: set, today: str) -> tuple:
    bars = _bars(con, {o["ticker"]: o["fire_date"] for o in orders})
    keep, opened, expired = [], [], []
    for o in orders:
        if o["ticker"] in held:
            expired.append({**o, "why": "ticker already open in the shadow book", "logged": today}); continue
        bs = bars.get(o["ticker"], [])
        fill = None
        for i, (d, op, hi, lo, cl, atr) in enumerate(bs[:EXPIRE_BARS]):
            if lo <= o["below"] and cl > op:                       # dip-and-reclaim
                fill = (d, cl, atr, i + 1); break
        if fill is None:
            if len(bs) >= EXPIRE_BARS:
                expired.append({**o, "why": f"no dip-and-reclaim in {EXPIRE_BARS} bars", "logged": today})
            else:
                keep.append(o)
            continue
        d, cl, atr, k = fill
        inval = o.get("struct_stop")
        if inval and cl <= float(inval):
            expired.append({**o, "why": f"reclaim close {cl} at/below the structural stop {inval} — plan invalidated", "logged": today})
            continue
        trail = min(TRAIL_MAX, max(TRAIL_MIN, ATR_K * atr / cl)) if atr and cl > 0 else 0.25
        opened.append({**o, "entry": round(cl, 4), "opened": d, "wait_bars": k, "stop": round(cl * (1 - HARD_STOP), 4),
                       "trail": round(trail, 4), "shares": round(NOTIONAL / cl, 4)})
        held.add(o["ticker"])
    return keep, opened, expired


def _ls_lookup(rows: list) -> dict:
    """{(ticker, fire_date): (ls_pct, lsg_pct)} from the LS history; {} when the file is missing. Never raises."""
    want = {(r.get("ticker"), r.get("fire_date")) for r in rows if r.get("ticker") and r.get("fire_date")}
    if not want or not os.path.exists(LS_HIST):
        return {}
    try:
        import pandas as pd
        Z = pd.read_parquet(LS_HIST, columns=["ticker", "date", "ls_pct", "lsg_pct"],
                            filters=[("ticker", "in", sorted({t for t, _ in want})), ("date", "in", sorted({d for _, d in want}))])
        out = {}
        for t, d, p, g in zip(Z.ticker, Z.date, Z.ls_pct, Z.lsg_pct):
            if (t, d) in want:
                out[(t, d)] = (int(p), int(g) if g == g else None)
        return out
    except Exception:
        return {}


def _stamp_ls(rows: list, today: str) -> int:
    """Set ls_pct / lsg_pct on rows that do not have them yet (the fire bar's LS); returns how many were stamped."""
    todo = [r for r in rows if r.get("ls_pct") is None]
    m = _ls_lookup(todo)
    n = 0
    for r in todo:
        v = m.get((r.get("ticker"), r.get("fire_date")))
        if v is not None:
            r["ls_pct"], r["lsg_pct"], r["ls_stamped"] = v[0], v[1], today
            n += 1
    return n


def _new_orders(res: dict, placed: list, busy: set, done: set, today: str) -> list:
    """Today's candidates → shadow orders: every eligible decision (📙 passed) + every gate-vetoed fire with a fire bar
    (📙 vetoed control)."""
    trace = {r["ticker"]: r for r in res.get("trace", []) or []}
    strict_ordered = {p.get("ticker") for p in placed or []}
    pool = res.get("decisions_all") or res.get("watchlist") or []
    n_day = len(pool)
    out, seen = [], set()
    for rank, d in enumerate(pool, 1):
        tk, pb = d.get("ticker"), d.get("pullback")
        if not tk or not pb or not d.get("edge") or tk in busy or tk in seen:
            continue
        o = {"ticker": tk, "cls": "passed", "edge": d.get("edge"), "edge_title": d.get("edge_title"), "tier": d.get("tier"),
             "sector": d.get("sector"), "fire_date": str(pb["fire_date"])[:10], "below": round(float(pb["below"]), 4),
             "struct_stop": d.get("struct_stop") or d.get("stop"), "planned_entry": d.get("entry"),
             "size_mult": d.get("size_mult"), "rank": rank, "n_day": n_day,
             "stage": (trace.get(tk) or {}).get("stage"), "strict_ordered": tk in strict_ordered,
             "as_of": res.get("as_of"), "placed": today}
        if _eid(o) in done:
            continue
        seen.add(tk); out.append(o)
    for d in res.get("decisions_held") or []:                 # BUY on tickers STRICT already holds — stage "held", no rank
        tk, pb = d.get("ticker"), d.get("pullback")
        if not tk or not pb or not d.get("edge") or tk in busy or tk in seen:
            continue
        o = {"ticker": tk, "cls": "passed", "edge": d.get("edge"), "edge_title": d.get("edge_title"), "tier": d.get("tier"),
             "sector": d.get("sector"), "fire_date": str(pb["fire_date"])[:10], "below": round(float(pb["below"]), 4),
             "struct_stop": d.get("struct_stop") or d.get("stop"), "planned_entry": d.get("entry"),
             "size_mult": d.get("size_mult"), "rank": None, "n_day": n_day, "stage": "held", "strict_ordered": False,
             "as_of": res.get("as_of"), "placed": today}
        if _eid(o) in done:
            continue
        seen.add(tk); out.append(o)
    n_veto = sum(1 for r in trace.values() if r.get("stage") == "gate")
    for r in trace.values():
        fb, tk = r.get("fire_bar"), r.get("ticker")
        if r.get("stage") != "gate" or not fb or fb[0] is None or not r.get("edge") or tk in busy or tk in seen:
            continue
        o = {"ticker": tk, "cls": "vetoed", "edge": r.get("edge"), "gate": str(r.get("reason") or "")[:160],
             "fire_date": str(fb[1])[:10], "below": round(float(fb[0]), 4), "struct_stop": None, "rank": None,
             "n_day": n_veto, "stage": "gate", "strict_ordered": False, "as_of": res.get("as_of"), "placed": today}
        if _eid(o) in done:
            continue
        seen.add(tk); out.append(o)
    return out


def observe(res: dict | None = None, placed: list | None = None, apply: bool = True) -> dict:
    """One daily pass: close → fill → queue today's candidates (res = live.run_universe output; None = maintenance only)."""
    from .runlog import track
    with track("shadow.observe" if apply else "shadow.preview") as run:
        out = _observe(res, placed, apply)
        run.set(detail=f"new {out['new_orders']} · filled {out['filled']} · closed {out['closed']} · open {out['open']}")
        return out


def _observe(res, placed, apply):
    import duckdb
    from studio.db import tf_db_path
    today = dt.date.today().isoformat()
    meta = _jload(P_META, {})
    pend, pos = _jload(P_PENDING, []), _jload(P_OPEN, [])
    closed_all, exp_all = _lines(P_CLOSED), _lines(P_EXPIRED)
    con = duckdb.connect(tf_db_path("1d"), read_only=True)
    try:
        try:                                                     # 🧬 split rebase of the 1D store → same basis here
            from . import split_adjust
            _lm = split_adjust.rebase_log(con)
            split_adjust.adjust_positions(pos, con, _lm); split_adjust.adjust_orders(pend, con, _lm)
        except Exception:
            pass
        pos, closed = _close_pass(con, pos, today, _spy(con))
        held = {p["ticker"] for p in pos}
        pend, opened, expired = _fill_pass(con, pend, held, today)
        pos += opened
        done = {_eid(x) for x in pos + pend + closed_all + exp_all + closed + expired}
        busy = held | {o["ticker"] for o in pend}
        new = _new_orders(res, placed, busy, done, today) if res else []
        pend += new
        _stamp_ls(pend + pos, today)                             # 🧩 report-only flag; retried until the morning score exists
    finally:
        con.close()
    if apply:
        meta.setdefault("start", today)
        meta["last_run"] = today
        if res:
            meta["last_as_of"] = res.get("as_of")
        _jsave(P_OPEN, pos); _jsave(P_PENDING, pend); _jsave(P_META, meta)
        _append(P_CLOSED, closed); _append(P_EXPIRED, expired)
        try:
            write_report()
        except Exception:
            pass
    return {"applied": apply, "new_orders": len(new), "new_passed": sum(1 for o in new if o["cls"] == "passed"),
            "new_vetoed": sum(1 for o in new if o["cls"] == "vetoed"), "filled": len(opened), "expired": len(expired),
            "closed": len(closed), "open": len(pos), "pending": len(pend)}


# ───────────────────────────── what it learned ─────────────────────────────
def _agg(rows: list) -> dict:
    """Trade count, days, and the DAY-CLUSTERED mean (mean of each fire day's mean) beside the plain mean and median."""
    if not rows:
        return {"n": 0}
    r = sorted(x["ret_pct"] for x in rows)
    by_day = defaultdict(list)
    for x in rows:
        by_day[x.get("fire_date")].append(x["ret_pct"])
    dm = [sum(v) / len(v) for v in by_day.values()]
    n = len(r)
    ex = defaultdict(list)                                      # the same day mean, net of SPY over each trade's own days
    for x in rows:
        if x.get("excess_pct") is not None:
            ex[x.get("fire_date")].append(x["excess_pct"])
    exm = [sum(v) / len(v) for v in ex.values()]
    return {"n": n, "days": len(by_day), "mean": round(sum(r) / n, 2),
            "day_mean_vs_spy": round(sum(exm) / len(exm), 2) if exm else None, "median": round(r[n // 2] if n % 2 else (r[n // 2 - 1] + r[n // 2]) / 2, 2),
            "win": round(sum(1 for x in r if x > 0) / n * 100, 1), "day_mean": round(sum(dm) / len(dm), 2),
            "pnl": round(sum(x.get("pnl") or 0 for x in rows), 2)}


# ───────────────────────────── 🔁 loop-closer rules (written 2026-11-02, before any shadow trade closed) ─────────────────────────────
# User: "да, добавь эти правила в Loop closer". Each rule compares DAY means (fire_date), CI = day bootstrap 2.5-97.5 %, seed fixed.
# They only PROPOSE (brain/loopclose.py); nothing is applied without the user's ✅, and a gate / rank finding is a reason for a sealed
# study, not a rule change by itself.
#   R1 gates   ⛔ vetoed beat ✅ passed: mean(passed − vetoed) over shared days ≤ −1.0 pp AND CI upper < 0, ≥ 40 shared days
#              (overall, and per gate with ≥ 40 shared days)
#   R2 rank    📘 STRICT-allocated not better than "no slot": mean(allocated − no slot) ≤ 0 AND CI upper < +0.5 pp, ≥ 40 shared days
#   R3 setup   a setup's ✅ passed day mean CI upper < 0, ≥ 30 days and ≥ 60 trades → propose ×0.5 (like drift 🟡)
R1_DAYS, R1_PP = 40, -1.0
R2_DAYS, R2_HI = 40, 0.5
R3_DAYS, R3_N = 30, 60
_SEED, _B = 20261102, 2000


def _day_means(rows) -> dict:
    by = defaultdict(list)
    for x in rows:
        by[x.get("fire_date")].append(x["ret_pct"])
    return {d: sum(v) / len(v) for d, v in by.items()}


def _boot(vals) -> dict:
    import numpy as np
    v = np.asarray(vals, float)
    if len(v) == 0:
        return {"days": 0, "mean": None, "lo": None, "hi": None}
    rng = np.random.default_rng(_SEED)
    bs = v[rng.integers(0, len(v), (_B, len(v)))].mean(1)
    return {"days": int(len(v)), "mean": round(float(v.mean()), 3), "lo": round(float(np.quantile(bs, 0.025)), 3),
            "hi": round(float(np.quantile(bs, 0.975)), 3)}


def _paired(a_rows, b_rows) -> dict:
    a, b = _day_means(a_rows), _day_means(b_rows)
    common = sorted(set(a) & set(b))
    return _boot([a[d] - b[d] for d in common])


def monitor(closed: list | None = None) -> dict:
    closed = _lines(P_CLOSED) if closed is None else closed
    p = [x for x in closed if x.get("cls") == "passed"]
    v = [x for x in closed if x.get("cls") == "vetoed"]
    out = {"rules": {"R1": f"passed − vetoed ≤ {R1_PP} pp & CI upper < 0, ≥ {R1_DAYS} shared days",
                     "R2": f"allocated − no slot ≤ 0 & CI upper < +{R2_HI} pp, ≥ {R2_DAYS} shared days",
                     "R3": f"setup day-mean CI upper < 0, ≥ {R3_DAYS} days & ≥ {R3_N} trades"}}
    g = _paired(p, v)
    g["fires"] = bool(g["days"] >= R1_DAYS and g["mean"] <= R1_PP and g["hi"] < 0)
    out["gates_all"] = g
    gates = defaultdict(list)
    for x in v:
        gates[str(x.get("gate") or "").replace("gate:", "").strip().split(" — ")[0][:60] or "?"].append(x)
    out["gates_each"] = {}
    for name, rows in gates.items():
        r = _paired(p, rows)
        r["fires"] = bool(r["days"] >= R1_DAYS and r["mean"] <= R1_PP and r["hi"] < 0)
        out["gates_each"][name] = r
    r2 = _paired([x for x in p if x.get("stage") in ("allocated", "ordered", "skipped")],
                 [x for x in p if x.get("stage") == "not_allocated"])
    r2["fires"] = bool(r2["days"] >= R2_DAYS and r2["mean"] <= 0 and r2["hi"] < R2_HI)
    out["rank"] = r2
    by_setup = defaultdict(list)
    for x in p:
        by_setup[x.get("edge")].append(x)
    out["setups"] = {}
    for sid, rows in by_setup.items():
        r = _boot(list(_day_means(rows).values()))
        r.update(n=len(rows), title=rows[0].get("edge_title") or sid,
                 fires=bool(r["days"] >= R3_DAYS and len(rows) >= R3_N and r["hi"] is not None and r["hi"] < 0))
        out["setups"][sid] = r
    return out


def summary() -> dict:
    meta = _jload(P_META, {})
    pend, pos = _jload(P_PENDING, []), _jload(P_OPEN, [])
    closed, exp = _lines(P_CLOSED), _lines(P_EXPIRED)
    out = {"built": dt.datetime.now().isoformat(timespec="seconds"), "start": meta.get("start"), "last_run": meta.get("last_run"),
           "last_as_of": meta.get("last_as_of"), "notional": NOTIONAL,
           "open": len(pos), "pending": len(pend), "closed": len(closed), "expired": len(exp),
           "open_by_cls": {c: sum(1 for p in pos if p.get("cls") == c) for c in ("passed", "vetoed")},
           "open_unrealized_mean": round(sum(p.get("unrealized_pct") or 0 for p in pos) / len(pos), 2) if pos else None,
           "open_vs_spy_mean": (round(sum(p["unrealized_vs_spy"] for p in pos if p.get("unrealized_vs_spy") is not None) /
                                      max(1, sum(1 for p in pos if p.get("unrealized_vs_spy") is not None)), 2)
                                if any(p.get("unrealized_vs_spy") is not None for p in pos) else None)}
    # how often a pullback order fills at all (filled = open + closed; the rest expired)
    for c in ("passed", "vetoed"):
        f = sum(1 for x in pos + closed if x.get("cls") == c)
        e = sum(1 for x in exp if x.get("cls") == c)
        out.setdefault("fill_rate", {})[c] = round(f / (f + e) * 100, 1) if f + e else None
    out["by_class"] = {c: _agg([x for x in closed if x.get("cls") == c]) for c in ("passed", "vetoed")}
    # 🪓 right-edge censoring (routine 2026-11-20): with a 60-bar time stop and an ATR×12 trail, the only trades that can
    # close in the first weeks are −15 % stop-outs, so `by_class` (closed only) is a stop-out sample, not the book's result.
    # by_class_mtm = every FILLED trade, closed at its realized return and open marked to the last close (same _agg).
    mtm = [dict(x) for x in closed] + [{"cls": x.get("cls"), "fire_date": x.get("fire_date"), "ret_pct": x.get("unrealized_pct"),
                                        "excess_pct": x.get("unrealized_vs_spy"),
                                        "pnl": NOTIONAL * x["unrealized_pct"] / 100}
                                       for x in pos if x.get("unrealized_pct") is not None]
    out["by_class_mtm"] = {c: _agg([x for x in mtm if x.get("cls") == c]) for c in ("passed", "vetoed")}
    out["censoring"] = {"closed_stopouts_pct": round(sum(1 for x in closed if (x.get("ret_pct") or 0) <= -14.99) / len(closed) * 100, 1)
                        if closed else None,
                        "note": "closed-only stats are censored (only stops can close early); read by_class_mtm until the time stop has run"}
    out["new_held_today"] = sum(1 for x in pend if x.get("stage") == "held" and x.get("placed") == meta.get("last_run"))
    p = [x for x in closed if x.get("cls") == "passed"]
    out["ls_flag"] = _ls_report(closed, pos, pend)
    out["by_stage"] = {"STRICT allocated": _agg([x for x in p if x.get("stage") in ("allocated", "ordered", "skipped")]),
                       "not allocated (no slot)": _agg([x for x in p if x.get("stage") == "not_allocated"]),
                       "already held in STRICT": _agg([x for x in p if x.get("stage") == "held"])}
    out["by_tier"] = {t: _agg([x for x in p if x.get("tier") == t]) for t in sorted({x.get("tier") or "?" for x in p})}
    q = defaultdict(list)                                       # the Brain's own rank inside the day, in fifths
    for x in p:
        if x.get("rank") and x.get("n_day"):
            q[min(5, int((x["rank"] - 1) / max(1, x["n_day"]) * 5) + 1)].append(x)
    out["by_rank_fifth"] = {f"Q{k}": _agg(v) for k, v in sorted(q.items())}
    e = defaultdict(list)
    for x in p:
        e[x.get("edge_title") or x.get("edge")].append(x)
    out["by_setup"] = sorted(({"setup": k, **_agg(v)} for k, v in e.items()), key=lambda r: -r["n"])[:25]
    out["exit_reasons"] = dict(sorted(((k, sum(1 for x in closed if (x.get("reason") or "").split(" (")[0].split("-")[0] == k))
                                       for k in {(x.get("reason") or "").split(" (")[0].split("-")[0] for x in closed}), key=lambda kv: -kv[1]))
    # the lists themselves (user 2026-11-02 "почему я не вижу лист?") — every open position and every waiting order
    out["open_list"] = sorted(({k: x.get(k) for k in ("ticker", "cls", "stage", "edge_title", "edge", "fire_date", "opened", "entry",
                                                     "last", "last_date", "bars_held", "unrealized_pct", "unrealized_vs_spy", "stop", "trail", "ls_pct")}
                               for x in pos), key=lambda r: -(r.get("unrealized_pct") or 0))
    out["pending_list"] = sorted(({k: x.get(k) for k in ("ticker", "cls", "stage", "edge_title", "edge", "fire_date", "below", "rank", "ls_pct")}
                                  for x in pend), key=lambda r: (r.get("cls") != "passed", r.get("rank") or 10**6, r.get("ticker")))
    try:
        mon = monitor(closed)
        out["monitor"] = {"rules": mon["rules"], "gates_all": mon["gates_all"], "rank": mon["rank"],
                          "gates_fired": [k for k, r in mon["gates_each"].items() if r["fires"]],
                          "setups_fired": [r["title"] for r in mon["setups"].values() if r["fires"]],
                          "setups_max_days": max([r["days"] for r in mon["setups"].values()] or [0])}
    except Exception as e:
        out["monitor"] = {"error": str(e)[:160]}
    out["recent_closed"] = [{k: x.get(k) for k in ("ticker", "cls", "edge_title", "edge", "stage", "opened", "closed", "ret_pct",
                                                   "excess_pct", "reason", "ls_pct")}
                            for x in sorted(closed, key=lambda x: x.get("closed") or "", reverse=True)[:30]]
    return out


def _ls_report(closed: list, pos: list, pend: list) -> dict:
    """🧩 LS ≤ 10 report-only split (LS_VETO_V1). Closed rows without a stamp are looked up here (not persisted)."""
    late = _ls_lookup([x for x in closed if x.get("ls_pct") is None])
    def lsp(x):
        v = x.get("ls_pct")
        if v is None:
            v = (late.get((x.get("ticker"), x.get("fire_date"))) or (None,))[0]
        return v
    out = {"rule": f"🧩LS ≤ {LS_VETO} = LS_VETO_V1 FORWARD_CANDIDATE (2024-26 −1.5 pp, 25/28 months; fading in 2026) — REPORT-ONLY, "
                   "nothing is vetoed; forward read ≥ 2027-04-01", "seal": "1a7064976760f12e"}
    for c in ("passed", "vetoed"):
        rows = [x for x in closed if x.get("cls") == c]
        le = [x for x in rows if lsp(x) is not None and lsp(x) <= LS_VETO]
        gt = [x for x in rows if lsp(x) is not None and lsp(x) > LS_VETO]
        out[c] = {"LS<=10": _agg(le), "LS>10": _agg(gt), "LS n/a": sum(1 for x in rows if lsp(x) is None)}
        if c == "passed":
            out["passed_paired_le_minus_gt"] = _paired(le, gt)       # same fire days; expectation ≈ −1.5 pp
    op = [x for x in pos if x.get("ls_pct") is not None and x["ls_pct"] <= LS_VETO]
    out["open_flagged"] = len(op)
    out["open_flagged_unrealized_mean"] = round(sum(x.get("unrealized_pct") or 0 for x in op) / len(op), 2) if op else None
    out["open_other_unrealized_mean"] = (round(sum(x.get("unrealized_pct") or 0 for x in pos if x not in op) / max(1, len(pos) - len(op)), 2)
                                         if len(pos) > len(op) else None)
    out["pending_flagged"] = sum(1 for x in pend if x.get("ls_pct") is not None and x["ls_pct"] <= LS_VETO)
    out["unstamped"] = sum(1 for x in pos + pend if x.get("ls_pct") is None)
    return out


def write_report() -> dict:
    s = summary()
    os.makedirs(os.path.dirname(REPORT), exist_ok=True)
    tmp = REPORT + ".tmp"
    with open(tmp, "w") as f:
        json.dump(s, f, ensure_ascii=False, default=str)
    os.replace(tmp, REPORT)
    return s


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    if cmd == "stamp-ls":                                      # one-off: stamp the 🧩 LS flag on waiting / open rows now
        pend, pos = _jload(P_PENDING, []), _jload(P_OPEN, [])
        n = _stamp_ls(pend + pos, dt.date.today().isoformat())
        _jsave(P_PENDING, pend); _jsave(P_OPEN, pos); write_report()
        print(json.dumps({"stamped": n, "rows": len(pend) + len(pos)}))
    elif cmd == "maintain":
        print(json.dumps(observe(None, None, apply="--dry" not in sys.argv), ensure_ascii=False, default=str))
    else:
        print(json.dumps(write_report(), ensure_ascii=False, default=str, indent=1))
