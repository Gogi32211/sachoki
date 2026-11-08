"""brain/policy.py — 📏 the exit + sizing policy of the paper books (2026-10-25, user: "ki, gamosvla da zomebi gaakete
STRICT-shi").

Why it changed. The live Brain traded an exit and a sizing that no study had validated:
  EXIT_COMPARE_V1 (d2957b12d633d7fc)  same 141,327 pullback trades: the Book exit (15 % hard stop + ATR×12 trail + 60 bars)
                                      beats the tight structural stop by +1.41 pp per trade [+0.86, +1.99], MINE and VERIFY.
  BRAIN_ACCOUNT_WATERFALL_V1          the structural stop costs ~2 pp/yr and the risk-based sizing + envelope another ~2
                                      (only ~40 % of capital invested).
  QUALITY_BOOK_V1 (explored pair)     pullback + Book exit + 10 equal slots vs the live pipeline, 50 paired runs from
                                      2022-02-25: Sharpe better 43/50, CAGR 43/50, Calmar 42/50; maxDD −7.9 pp deeper
                                      (it is ~97 % invested instead of ~42 %). Exploratory — STRICT itself is the forward check.

"book_equal" (live from 2026-10-26):
  stop      fill price x 0.85 (hard 15 %), set when the pullback order fills; the STRUCTURAL stop is kept only as the
            plan's invalidation level (a reclaim closing at/below it = no trade, pending.py)
  trail     unchanged: clip(12 x ATR%, 15 %, 60 %) from the peak; 60-bar time stop; gap-aware (live.auto_close)
  size      equal weight: (booked equity / SLOTS) x regime risk-mult x gate mult (the validated multipliers stay),
            capped at 1 % of ADV; no risk-per-trade sizing, no 12 % cap, no high-vol / streak downgrades
  slots     at most SLOTS open positions — enforced when an order FILLS (orders are ranked; first fills take the slots)
  envelope  sector <= 40 % of capital; drawdown throttle {5 %: x0.75, 10 %: x0.50, 15 %: x0.25} kept;
            no total-risk cap, no cash reserve; at most MAX_ORDERS live orders
Positions opened before the switch keep the stop they were opened with. Switch back: MODE = "structural_risk".
"""
from __future__ import annotations

MODE = "book_equal"            # "book_equal" (2026-10-26 →) | "structural_risk" (the old policy)
SINCE = "2026-10-26"
SLOTS = 10
HARD_STOP = 0.15
MAX_ORDERS = 20
ADV_CAP = 0.01


def book_equal() -> bool:
    return MODE == "book_equal"


def portfolio_cfg(equity: float | None = None):
    """PortfolioConfig for the active policy (book_equal: sector cap + throttle only). `equity` = the book's current
    equity — the caps are a share of it (Brain Map audit 2026-11-01: they were a share of a fixed $10,000)."""
    from .portfolio import PortfolioConfig
    cap = {"capital": float(equity)} if equity and float(equity) > 0 else {}
    if not book_equal():
        return PortfolioConfig(**cap)
    return PortfolioConfig(max_total_risk_pct=10.0, max_gross_pct=2.0, cash_reserve_pct=0.0, **cap)


def equal_shares(equity: float, price: float, mult: float = 1.0, adv_dollars: float | None = None) -> int:
    if not (price and price > 0 and equity and equity > 0):
        return 0
    val = equity / SLOTS * max(0.0, float(mult))
    if adv_dollars:
        val = min(val, ADV_CAP * float(adv_dollars))
    return int(val / price)


# 🌡 vol-target slot limit — SHADOW / report-only (user 2026-11-05 "ki, 3 gaakete — chrdilshi da forward testi daluqe").
# REGIME_EXPO_V1 (5f23e076021c7a71): slots = round(10 x clip(16 % / SPY 20-day realised vol, 0.3, 1)) was BETTER on the
# 2004-21 Edge account (Sharpe 44/50 both windows, maxDD −68→−43 / −50→−31) but worse on 2022-26 (14/50). Shown, never
# applied: SLOTS stays 10 until VOLTGT_FWD_V1 is read (2028-02-07) and the user decides.
VT_TARGET, VT_FLOOR = 0.16, 0.3


def vol_target_shadow() -> dict:
    """{as_of, rv20, slots, applied: False} from SPY closes in the 1d DB (read-only)."""
    try:
        import duckdb, numpy as np
        from studio.db import tf_db_path
        con = duckdb.connect(tf_db_path("1d"), read_only=True)
        rows = con.execute("SELECT CAST(date AS VARCHAR)[:10] d, any_value(close) c FROM bars WHERE ticker='SPY' "
                           "GROUP BY 1 ORDER BY 1 DESC LIMIT 21").fetchall()
        con.close()
        c = np.array([r[1] for r in rows[::-1]], float)
        if len(c) < 21:
            return {"error": "fewer than 21 SPY closes"}
        rv = float(np.std(np.diff(np.log(c)), ddof=1) * np.sqrt(252))
        slots = int(round(SLOTS * min(max(VT_TARGET / max(rv, 1e-9), VT_FLOOR), 1.0)))
        return {"as_of": rows[0][0], "rv20": round(rv, 4), "slots": slots, "slots_live": SLOTS, "applied": False,
                "study": "REGIME_EXPO_V1 5f23e076021c7a71", "forward": "VOLTGT_FWD_V1, read 2028-02-07"}
    except Exception as e:
        return {"error": str(e)[:200]}



# 📏 per-position ATR sizing — SHADOW / report-only (user 2026-11-08 "ki, shadow-xazad daamate").
# POS_RISK_SIZE_V1 (f10ef820bc798e18): size = equal slot x min(0.0269 / ATR%, 2) cut maxDD in every window (2004-12 −67→−52,
# 2013-21 −47→−39, 2022-26 −30→−25; weight-permutation placebo ≈ 0) but Sharpe better only 2004-12 (41/50; 2013-21 17/50,
# CAGR −0.8 pp/yr) = NO_CLEAR_DIFFERENCE, crash insurance. Shown, never applied: positions stay equal-weight.
AS_REF, AS_CAP = 0.0269061, 2.0


def atr_size_shadow() -> dict:
    """{as_of, rows: [{ticker, atrp, w}], gross_live, gross_shadow, applied: False} for the STRICT book's open positions;
    ATR% = atr_14 / close on the fire bar (else the last bar on or before the open date) from the 1d DB (read-only)."""
    try:
        import os, json, duckdb
        from studio.db import tf_db_path
        bk = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "book.json")))
        pos = [p for p in bk.get("positions", []) if p.get("filled", True)]
        if not pos:
            return {"rows": [], "applied": False}
        con = duckdb.connect(tf_db_path("1d"), read_only=True); rows = []
        for p in pos:
            d = p.get("fire_date") or p.get("opened")
            r = con.execute("SELECT CAST(date AS VARCHAR)[:10], any_value(atr_14), any_value(close) FROM bars WHERE ticker = ? "
                            "AND CAST(date AS VARCHAR)[:10] <= ? AND atr_14 > 0 GROUP BY 1 ORDER BY 1 DESC LIMIT 1", [p["ticker"], d]).fetchone()
            if not r or not r[2]:
                continue
            a = float(r[1]) / float(r[2])
            rows.append({"ticker": p["ticker"], "on": r[0], "atrp": round(a, 4), "w": round(min(AS_REF / a, AS_CAP), 2)})
        con.close()
        n = len(rows)
        return {"rows": sorted(rows, key=lambda x: -x["w"]), "gross_live": round(n / SLOTS, 2),
                "gross_shadow": round(min(sum(x["w"] for x in rows) / SLOTS, 1.0), 2), "applied": False,
                "study": "POS_RISK_SIZE_V1 f10ef820bc798e18 — NO_CLEAR_DIFFERENCE (maxDD ↓ everywhere, Sharpe ↑ only 2004-12)"}
    except Exception as e:
        return {"error": str(e)[:200]}
