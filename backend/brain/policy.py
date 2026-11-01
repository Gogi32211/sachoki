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
