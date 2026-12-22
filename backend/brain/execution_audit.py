"""brain/execution_audit.py — does the paper execution match the backtest? (READ-ONLY over the books, 2026-10-24)

Questions, for BOTH paper books (📘 STRICT brain/book.json + pending.json + book_archive_*.json; 📗 FULL book_full.json +
pending_full.json):
  1. FILL RATE of pullback orders per setup, live vs the historical fill rate under the same rule (brain.expectation).
  2. EXPIRED (never filled) orders: the SHADOW outcome had we bought the fire bar's next open, same exit (order's own
     stop, ATR×12 trail, 60 bars) — the selection-bias check: are the fills the losers and the misses the winners?
  3. FILLED vs UNFILLED outcome, live and historical.
  4. ENTRY PRICE: realized entry vs the research backtest's open[D+1]+15bp.
  5. CLOSED TRADES: realized % vs the setup's distribution under the Brain's exit (percentile), the win count vs what the
     distribution predicts, and the SAME-DAY COHORT (every other fire of that setup on that fire date, same exit) — were
     the losses the tape or the trade?

pending.py DROPS expired orders from pending.json, so their history is otherwise lost. This module keeps its own
append-only ledger (data/brain_order_ledger.json) of every order it has ever seen in a pending file, plus whatever the
paper-loop log (~/Library/Logs/sachoki_paperloop.log) recorded. It never writes any brain/*.json.

Every number carries its n. Live samples are tiny; nothing here is a verdict below ~30 orders/trades per setup.

CLI (from backend/):  .venv/bin/python -m brain.execution_audit        -> reports/brain_daily/execution_audit.json
                      .venv/bin/python -m brain.execution_audit snapshot   (ledger only, cheap — no bars)
"""
from __future__ import annotations

import datetime as dt
import glob
import json
import math
import os
import re
import sys

import numpy as np

from . import expectation as X

_DIR = os.path.dirname(os.path.abspath(__file__))
ROOT = X.ROOT
LEDGER = os.path.join(ROOT, "data", "brain_order_ledger.json")
OUT = os.path.join(ROOT, "reports", "brain_daily", "execution_audit.json")
PAPERLOG = os.path.expanduser("~/Library/Logs/sachoki_paperloop.log")
BOOKS = {
    "STRICT": {"book": os.path.join(_DIR, "book.json"), "pending": os.path.join(_DIR, "pending.json"),
               "archives": sorted(glob.glob(os.path.join(_DIR, "book_archive_*.json")))},
    "FULL": {"book": os.path.join(_DIR, "book_full.json"), "pending": os.path.join(_DIR, "pending_full.json"), "archives": []},
}


def _j(p, default):
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return default


def _eid(o) -> str:
    return f"{o.get('ticker')}|{o.get('edge')}|{str(o.get('fire_date') or '')[:10]}"


def wilson(k: int, n: int, z: float = 1.96):
    if n == 0:
        return [None, None]
    p = k / n; d = 1 + z * z / n; c = p + z * z / (2 * n); h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return [round((c - h) / d, 3), round((c + h) / d, 3)]


def poisson_binomial_le(ps, k: int) -> float:
    """P(at most k successes) for independent Bernoulli(p_i)."""
    dist = np.zeros(len(ps) + 1); dist[0] = 1.0
    for p in ps:
        dist[1:] = dist[1:] * (1 - p) + dist[:-1] * p; dist[0] *= (1 - p)
    return float(dist[: k + 1].sum())


# ───────────────────────────── ledger ─────────────────────────────
def _log_orders() -> list:
    """Orders the paper loop reported as placed / taken / expired (STRICT book only — FULL runs elsewhere)."""
    out = []
    try:
        lines = open(PAPERLOG).read().splitlines()
    except Exception:
        return out
    ts = None
    for ln in lines:
        m = re.match(r"\[(\d{4}-\d\d-\d\d)", ln)
        if m:
            ts = m.group(1); continue
        if not ln.startswith("{"):
            continue
        try:
            d = json.loads(ln)
        except Exception:
            continue
        for p in d.get("placed", []) or []:
            if p.get("preview"):
                continue
            out.append({"book": "STRICT", "ticker": p.get("ticker"), "edge": p.get("edge"), "fire_date": p.get("fire_date"),
                        "below": p.get("below"), "seen": ts, "src": "paperloop.log placed"})
        for p in d.get("expired", []) or []:
            out.append({"book": "STRICT", **{k: p.get(k) for k in ("ticker", "edge", "fire_date", "below", "stop", "planned_entry")},
                        "seen": ts, "src": "paperloop.log expired", "why": p.get("why")})
    return [o for o in out if o.get("ticker") and o.get("fire_date")]


def snapshot() -> dict:
    """Append every order currently in either pending file (and in the paper-loop log) to the ledger. Idempotent by
    (book, event_id); later sightings only fill missing fields. Cheap: no DB."""
    led = _j(LEDGER, {"orders": {}})
    orders = led.setdefault("orders", {})
    today = dt.date.today().isoformat()
    seen = []
    for book, P in BOOKS.items():
        for o in _j(P["pending"], []):
            seen.append({"book": book, **{k: o.get(k) for k in ("ticker", "edge", "edge_title", "tier", "fire_date", "below",
                                                                 "stop", "planned_entry", "shares")},
                         "seen": today, "src": os.path.basename(P["pending"])})
    seen += _log_orders()
    new = 0
    for o in seen:
        if not o.get("fire_date") or not o.get("edge"):
            continue
        key = f"{o['book']}|{_eid(o)}"
        cur = orders.get(key)
        if cur is None:
            orders[key] = {k: v for k, v in o.items() if v is not None}; new += 1
        else:
            for k, v in o.items():
                if v is not None and cur.get(k) is None:
                    cur[k] = v
    led["updated"] = dt.datetime.now().isoformat(timespec="seconds")
    os.makedirs(os.path.dirname(LEDGER), exist_ok=True)
    tmp = LEDGER + ".tmp"
    with open(tmp, "w") as f:
        json.dump(led, f, indent=1, ensure_ascii=False)
    os.replace(tmp, LEDGER)
    return {"ledger_orders": len(orders), "new": new}


def ledger_start() -> str:
    """First day this ledger recorded an order from a pending file — the start of the complete order history (log-sourced
    rows carry the log's own, possibly earlier, timestamp and are not counted)."""
    days = [str(o["seen"])[:10] for o in _j(LEDGER, {}).get("orders", {}).values()
            if o.get("seen") and str(o.get("src", "")).startswith("pending")]
    return min(days) if days else "unknown"


# ───────────────────────────── audit ─────────────────────────────
def _trades(book: str) -> tuple[list, list]:
    P = BOOKS[book]
    doc = _j(P["book"], {"positions": [], "closed": []})
    closed = [dict(t, _src="archive") for a in P["archives"] for t in _j(a, {}).get("closed", [])]
    closed += [dict(t, _src="current") for t in doc.get("closed", [])]
    return closed, list(doc.get("positions", []))


def _infer_fire(Bk, F_by_tk, codes, ticker, opened) -> str | None:
    """Most recent fire of the setup's codes on `ticker` on or before `opened` (within 7 bars)."""
    rows = F_by_tk.get(ticker)
    if rows is None or not codes:
        return None
    cs = set(codes)
    j = Bk.last_on_or_before(ticker, opened)
    lo = Bk.D[max(Bk.starts_of[j], j - 7)] if j >= 0 else "0000"
    best = None
    for d, cstr in rows:
        if lo <= d <= opened[:10] and cs & set(cstr.split()):
            best = d if best is None or d > best else best
    return best


def run(write: bool = True) -> dict:
    snap = snapshot()
    led = _j(LEDGER, {"orders": {}})["orders"]
    Bk = X.Bars()
    F, fsrc = X.fires(db_max=Bk.max_date)
    EXP = X._load().get("setups", {})
    SC = X.setup_codes()
    F_by_tk: dict = {}
    for t, d, c in zip(F.ticker.to_numpy(), F.d.to_numpy(), F.codes.to_numpy()):
        F_by_tk.setdefault(t, []).append((str(d), c))
    S = (Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.starts_of, Bk.ends_of)

    def sim(b, below, stop, mode, gap=False, cost=0.0):
        r = X.brain_sim(*S, np.array([b], np.int64), np.array([below if below is not None else np.nan], float),
                        np.array([stop if stop is not None else np.nan], float), mode, gap, cost)
        return {k: (v[0].item() if hasattr(v[0], "item") else v[0]) for k, v in
                zip(("filled", "q", "entry", "stop", "ret", "hold", "why"), r)}

    WHY = {0: "unresolved", 1: "structural stop", 2: "trail", 3: "60-bar time", 4: "open (mark-to-market)"}

    # ── 1-3 orders ── (status is re-derived from DB bars with pending.check_fills' rule; in_journal says whether the
    # paper loop has acted on it yet — a "filled" order not in the journal is a fill the next paper-loop run will book)
    jr_events = {}
    for book in BOOKS:
        cl, op = _trades(book)
        for t in cl + op:
            if t.get("fire_date"):
                jr_events[f"{book}|{_eid(t)}"] = t
    orders = []
    for key, o in sorted(led.items()):
        b = Bk.last_on_or_before(o["ticker"], o["fire_date"])
        if b < 0 or Bk.D[b] != o["fire_date"][:10]:
            orders.append({**o, "status": "no bar for fire_date"}); continue
        s = sim(b, o.get("below"), o.get("stop"), 0)
        st = {1: "filled", 0: "expired", -1: "waiting"}[s["filled"]]
        row = {k: o.get(k) for k in ("book", "ticker", "edge", "fire_date", "below", "stop", "src")}
        row["status"] = st
        jt = jr_events.get(key)
        row["in_journal"] = jt is not None
        if jt is not None:
            row["journal_entry"] = jt.get("entry"); row["journal_opened"] = jt.get("opened")
        row["bars_after_fire"] = int(Bk.ends_of[b] - b - 1)
        o1 = Bk.o[b + 1] if b + 1 < Bk.ends_of[b] else None
        row["backtest_entry_open1_15bp"] = round(float(o1) * (1 + X.S_), 4) if o1 else None
        if st == "filled":
            q = s["q"]
            row.update({"fill_date": Bk.D[q], "fill_price": round(s["entry"], 4),
                        "entry_vs_backtest_pct": round((s["entry"] / (o1 * (1 + X.S_)) - 1) * 100, 3) if o1 else None,
                        "sim_ret_pct": round(s["ret"], 3) if s["ret"] == s["ret"] else None, "sim_exit": WHY[s["why"]]})
        if st in ("expired", "filled") and o1:
            sh = sim(b, o.get("below"), o.get("stop"), 1)
            row.update({"shadow_next_open_ret_pct": round(sh["ret"], 3) if sh["ret"] == sh["ret"] else None,
                        "shadow_exit": WHY[sh["why"]]})
        orders.append(row)

    by_setup: dict = {}
    for r in orders:
        if r.get("status") not in ("filled", "expired"):
            continue
        g = by_setup.setdefault((r["book"], r["edge"]), {"filled": 0, "expired": 0, "shadow_unfilled": [], "filled_ret": [],
                                                          "filled_shadow": [], "entry_vs_bt": []})
        g[r["status"]] += 1
        if r["status"] == "expired" and r.get("shadow_next_open_ret_pct") is not None:
            g["shadow_unfilled"].append(r["shadow_next_open_ret_pct"])
        if r["status"] == "filled":
            if r.get("sim_ret_pct") is not None:
                g["filled_ret"].append(r["sim_ret_pct"])
            if r.get("shadow_next_open_ret_pct") is not None:
                g["filled_shadow"].append(r["shadow_next_open_ret_pct"])
            if r.get("entry_vs_backtest_pct") is not None:
                g["entry_vs_bt"].append(r["entry_vs_backtest_pct"])
    fill_rows = []
    mean = lambda x: round(float(np.mean(x)), 3) if x else None
    for (book, edge), g in sorted(by_setup.items()):
        n = g["filled"] + g["expired"]; e = EXP.get(edge) or {}
        fill_rows.append({"book": book, "setup": edge, "n_resolved": n, "filled": g["filled"], "expired": g["expired"],
                          "fill_rate": round(g["filled"] / n, 3) if n else None, "fill_rate_ci95": wilson(g["filled"], n),
                          "hist_fill_rate": e.get("fill_rate"),
                          "live_filled_mean_ret": mean(g["filled_ret"]), "n_filled_ret": len(g["filled_ret"]),
                          "live_unfilled_shadow_mean_ret": mean(g["shadow_unfilled"]), "n_unfilled_shadow": len(g["shadow_unfilled"]),
                          "hist_filled_mean_ret": e.get("mean"),
                          "hist_unfilled_shadow_mean_ret": (e.get("shadow_unfilled_next_open") or {}).get("mean"),
                          "hist_filled_same_fires_next_open_mean": (e.get("filled_same_fires_next_open") or {}).get("mean"),
                          "live_entry_vs_backtest_pct_mean": mean(g["entry_vs_bt"]),
                          "hist_entry_vs_backtest_pct_median": e.get("entry_vs_open1_15bp_median_pct")})

    # ── 4-5 trades ──
    trades = []
    for book in BOOKS:
        closed, opn = _trades(book)
        for t, state in [(x, "closed") for x in closed] + [(x, "open") for x in opn]:
            edge = t.get("edge"); entry = float(t.get("entry") or 0); tk = t.get("ticker")
            if not entry:
                continue
            opened = str(t.get("opened") or "")[:10]
            if state == "closed":
                ret = (float(t.get("exit")) / entry - 1) * 100
            else:
                j = Bk.last_on_or_before(tk, dt.date.today().isoformat())
                ret = (Bk.c[j] / entry - 1) * 100 if j >= 0 else None
            fd = t.get("fire_date"); fd_src = "journal"
            if not fd:
                fd = _infer_fire(Bk, F_by_tk, (SC.get(edge) or {}).get("codes"), tk, opened); fd_src = "inferred" if fd else None
            # how was it entered? pullback orders carry fire_date+below in the journal; everything else is a direct entry
            entry_kind = "pullback" if t.get("below") is not None else "direct"
            if entry_kind == "direct" and fd:
                jb = Bk.last_on_or_before(tk, fd)
                if jb >= 0 and fd == opened and abs(entry / Bk.c[jb] - 1) < 0.005:
                    entry_kind = "direct_close_D"          # opened on the fire bar at its own close
            row = {"book": book, "src": t.get("_src", "current"), "state": state, "ticker": tk, "setup": edge, "opened": opened,
                   "closed": t.get("closed"), "entry": entry, "stop": t.get("stop"),
                   "stop_dist_pct": round((float(t["stop"]) / entry - 1) * 100, 2) if t.get("stop") else None,
                   "exit": t.get("exit"), "reason": t.get("reason"), "ret_pct": round(ret, 3) if ret is not None else None,
                   "entry_kind": entry_kind, "fire_date": fd, "fire_date_src": fd_src}
            e = EXP.get(edge) or {}
            if ret is not None and state == "closed":
                kind = {"pullback": "pullback", "direct_close_D": "close_D"}.get(entry_kind, "next_open")
                ref = e if kind == "pullback" else (e.get({"close_D": "all_fires_close_D", "next_open": "all_fires_next_open"}[kind]) or {})
                row["pctile"] = X.pctile(edge, ret, entry=kind)
                row["pctile_ref"] = kind
                row["hist_win"] = ref.get("win"); row["hist_median"] = ref.get("median")
                row["hist_stop_prob"] = ref.get("stop_prob")
            if fd:
                b = Bk.last_on_or_before(tk, fd)
                if b >= 0 and b + 1 < Bk.ends_of[b]:
                    o1 = Bk.o[b + 1] * (1 + X.S_)
                    row["entry_vs_backtest_pct"] = round((entry / o1 - 1) * 100, 3)
                # same-day cohort: every fire of this setup on fd (liquid >= $5), Brain exit, both entries
                codes = set((SC.get(edge) or {}).get("codes") or [])
                if codes:
                    m = (F.d.to_numpy() == fd)
                    sub = F[m]
                    ck = [tt for tt, cc in zip(sub.ticker, sub.codes) if codes & set(cc.split())]
                    ix = Bk.index_of(np.array(ck, dtype=object), np.array([fd] * len(ck), dtype=object)) if ck else np.array([], np.int64)
                    ix = ix[(ix >= 0)]
                    ix = ix[(Bk.c[ix] >= 5)] if len(ix) else ix
                    if len(ix):
                        nan = np.full(len(ix), np.nan)
                        fl, _, _, _, rp, _, wp = X.brain_sim(*S, ix, nan, nan, 0, False, 0.0)
                        _, _, _, _, rn, _, wn = X.brain_sim(*S, ix, nan, nan, 1, False, 0.0)
                        _, _, _, _, rc, _, wc = X.brain_sim(*S, ix, nan, nan, 2, False, 0.0)
                        okp = (fl == 1) & np.isfinite(rp); okn = np.isfinite(rn); okc = np.isfinite(rc)
                        row["cohort"] = {"n_fires": int(len(ix)), "fill_rate": round(float((fl == 1).mean()), 3),
                                         "pullback_mean": mean(list(rp[okp])), "pullback_win": round(float((rp[okp] > 0).mean()), 3) if okp.any() else None,
                                         "next_open_mean": mean(list(rn[okn])), "next_open_win": round(float((rn[okn] > 0).mean()), 3) if okn.any() else None,
                                         "close_D_mean": mean(list(rc[okc])), "close_D_win": round(float((rc[okc] > 0).mean()), 3) if okc.any() else None,
                                         "n_still_open": int(((wp == X.R_OPEN) & okp).sum() + ((wn == X.R_OPEN) & okn).sum())}
            trades.append(row)

    closed_rows = [r for r in trades if r["state"] == "closed"]
    summ = {}
    for book in BOOKS:
        cr = [r for r in closed_rows if r["book"] == book]
        if not cr:
            summ[book] = {"n_closed": 0}; continue
        wins = sum(1 for r in cr if (r["ret_pct"] or 0) > 0)
        ps = [r["hist_win"] for r in cr if r.get("hist_win") is not None]
        pct = [r["pctile"] for r in cr if r.get("pctile") is not None]
        days = sorted({r["opened"] for r in cr})
        summ[book] = {"n_closed": len(cr), "wins": wins, "expected_wins": round(sum(ps), 2) if ps else None,
                      "p_le_wins_if_independent": round(poisson_binomial_le(ps, wins), 4) if len(ps) == len(cr) else None,
                      "distinct_entry_days": len(days), "mean_pctile": round(float(np.mean(pct)), 1) if pct else None,
                      "n_with_pctile": len(pct),
                      "entry_kinds": {k: sum(1 for r in cr if r["entry_kind"] == k) for k in ("pullback", "direct_close_D", "direct")},
                      "mean_stop_dist_pct": round(float(np.mean([r["stop_dist_pct"] for r in cr if r["stop_dist_pct"] is not None])), 2),
                      "exit_reasons": {k: sum(1 for r in cr if (r.get("reason") or "") == k) for k in {r.get("reason") or "" for r in cr}},
                      "cohort_pullback_mean_avg": mean([r["cohort"]["pullback_mean"] for r in cr if r.get("cohort") and r["cohort"]["pullback_mean"] is not None]),
                      "cohort_close_D_mean_avg": mean([r["cohort"]["close_D_mean"] for r in cr if r.get("cohort") and r["cohort"]["close_D_mean"] is not None]),
                      "cohort_next_open_mean_avg": mean([r["cohort"]["next_open_mean"] for r in cr if r.get("cohort") and r["cohort"]["next_open_mean"] is not None]),
                      "note": "trades are clustered on few entry days (same tape), so the independence probability overstates surprise"}
    doc = {"built": dt.datetime.now().isoformat(timespec="seconds"), "bars_max_date": Bk.max_date,
           "expectations_built": X._load().get("built"), "ledger": snap,
           "order_history_note": "pending.py deletes expired orders; history = this module's ledger (from first run "
                                 + ledger_start() + ") + the paper-loop log. auto-take errored 2026-08-03..10-22 "
                                   "(\"'list' object has no attribute 'get'\"), so no pullback order was resolved live before 10-23.",
           "fill_by_setup": fill_rows, "orders": orders, "trades": trades, "summary": summ}
    if write:
        os.makedirs(os.path.dirname(OUT), exist_ok=True)
        tmp = OUT + ".tmp"
        with open(tmp, "w") as f:
            json.dump(doc, f, indent=1, ensure_ascii=False, default=str)
        os.replace(tmp, OUT)
    return doc


if __name__ == "__main__":
    os.chdir(os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "backend"))
    if len(sys.argv) > 1 and sys.argv[1] == "snapshot":
        print(json.dumps(snapshot()))
    else:
        d = run()
        print(json.dumps({"summary": d["summary"], "n_orders": len(d["orders"]), "fill_by_setup": d["fill_by_setup"]},
                         indent=1, ensure_ascii=False, default=str))
