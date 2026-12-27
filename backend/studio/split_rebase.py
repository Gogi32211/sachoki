"""studio/split_rebase.py — keep the 1D `bars` store on ONE price basis across stock splits.

Why (SPLIT_SEAM_AUDIT_1D, 2026-11-26, research_out/split_seam_audit_1d/): the nightly delta fetches each ticker's full
split-ADJUSTED history but stores only bars newer than the DB tail, so after a split every stored row stays on the old basis
(CRWD 4:1 on 2026-07-02: stored 772.74 → 191.25). The enricher (rsi_14 / atr_14 / avg_vol_20d / swings / wyckoff levels), the
forward-label backfill, edge_replay, the paper books and the analytics lake all recompute from the stored rows, so a seam turns
into fake −75 % forward returns, fake gap fires and fake stops.

The fix is a REBASE IN PLACE: rows before the seam get open/high/low/close ÷ f and volume × f, where f = old basis / new
basis (forward k:1 split → f = k, reverse 1:k → f = 1/k). Nothing else is rewritten:
  * every signal column written by api_bar_signals was computed on that night's own fetch (one basis) and is scale-free;
  * enricher columns are recomputed from OHLCV for the whole ticker by the next enrich pass;
  * forward labels (fwd_* / mfe_* / mae_*) of the rows within LABEL_DAYS before the seam are set NULL so the forward
    backfill refills them from the rebased closes (the labels span the seam, everything older is untouched).
Each rebase is written to `split_rebase_log` in the same DB file (it swaps atomically with the bars), which is how the paper
books learn the factor for positions they hold through a split (brain/split_adjust.py).

Two entry points:
  tail_factor(stored, fetched)   nightly self-heal: the stored tail disagrees with tonight's fresh fetch by one constant factor
  repair_from_csv(conn, path)    one-time repair of the seams listed by research_out/split_seam_audit_1d/detect.py
"""
from __future__ import annotations
import logging
import math
from datetime import date, timedelta, datetime, timezone

log = logging.getLogger(__name__)

PRICE_COLS = ("open", "high", "low", "close")
LABEL_COLS = ("fwd_1d", "fwd_3d", "fwd_5d", "fwd_10d", "fwd_20d", "fwd_30d", "fwd_60d", "fwd_90d",
              "mfe_5d", "mfe_10d", "mfe_20d", "mfe_30d", "mfe_60d",
              "mae_5d", "mae_10d", "mae_20d", "mae_30d",
              "hit_5pct_5d", "hit_10pct_5d", "hit_20pct_5d", "hit_30pct_10d", "hit_50pct_20d", "hit_2x_60d",
              "drop_10pct_5d", "drop_20pct_10d", "drop_30pct_20d")
LABEL_DAYS = 140            # calendar days before the seam whose forward labels cross it (90 bars ≈ 130 days)
MIN_LOG = math.log(1.2)     # a basis step smaller than ±20 % is never auto-rebased (splits-only adjustment; 3:2 = 1.5)
MAX_SPREAD = 0.01           # the stored/fetched ratio must be the same on every overlapping day (±1 %)
MIN_OVERLAP = 3
SPLIT_FACTORS = (2, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 25, 30, 40, 50, 100)


def ensure_log(conn) -> None:
    conn.execute("""CREATE TABLE IF NOT EXISTS split_rebase_log (
        ticker VARCHAR, seam_date DATE, factor DOUBLE, rows_rebased BIGINT, labels_cleared BIGINT,
        source VARCHAR, applied_at TIMESTAMP)""")


def tail_factor(stored: dict, fetched: list) -> float | None:
    """stored {YYYY-MM-DD: close} (the DB tail) vs fetched bar dicts (tonight's adjusted fetch). Returns f = stored / fetched
    when ≥ MIN_OVERLAP common dates agree on ONE ratio (spread ≤ MAX_SPREAD) that is ≥ 20 % away from 1, else None."""
    r = []
    for b in fetched or []:
        d = str(b.get("date", ""))[:10]
        sc = stored.get(d)
        try:
            fc = float(b.get("close"))
        except (TypeError, ValueError):
            continue
        if sc and fc and sc > 0 and fc > 0:
            r.append(sc / fc)
    if len(r) < MIN_OVERLAP:
        return None
    r.sort()
    med = r[len(r) // 2]
    if abs(math.log(med)) < MIN_LOG:
        return None
    if r[-1] / r[0] - 1 > MAX_SPREAD:
        return None
    return med


def _tol(sc: float) -> float:
    """relative tolerance of one stored/fetched ratio: 1 % + the stored price's cent rounding (0.63 stored for 6.300 / 10 → ±0.8 %)."""
    return 0.01 + 0.0051 / max(sc, 1e-9)


def seam_from_overlap(stored: dict, fetched: list):
    """(2026-11-30, the self-heal had never fired) stored {YYYY-MM-DD: close} vs tonight's adjusted fetch.
    Finds the LAST seam inside the overlap: an older block whose stored/fetched ratio is one constant f (|log f| ≥ log 1.2, every point
    within its rounding tolerance, ≥ MIN_OVERLAP points) followed by a newer block that agrees (ratio 1). Returns (f, seam_date) where
    seam_date = first date of the agreeing block, or (f, None) when the whole overlap is on the old basis (split since the last write:
    the caller uses the first new bar). None when the vendor data agrees with the store or no single factor explains it.
    Rounding-tolerant: sub-$1 stocks are stored to the cent, so a flat 1 % spread rejected every reverse split (SGLY 1:10, SPRC 1:5)."""
    pts = []
    for b in fetched or []:
        d = str(b.get("date", ""))[:10]; sc = stored.get(d)
        try:
            fc = float(b.get("close"))
        except (TypeError, ValueError):
            continue
        if sc and fc and sc > 0 and fc > 0:
            pts.append((d, sc, fc))
    pts.sort()
    if len(pts) < MIN_OVERLAP:
        return None
    k = len(pts)                                                     # newer block = pts[k:] agrees with the store (ratio ≈ 1)
    while k > 0 and abs(pts[k - 1][1] / pts[k - 1][2] - 1) <= _tol(pts[k - 1][1]):
        k -= 1
    old = pts[:k]
    if len(old) < MIN_OVERLAP:
        return None
    r = sorted(sc / fc for _, sc, fc in old); f = r[len(r) // 2]
    if abs(math.log(f)) < MIN_LOG:
        return None
    if any(abs(sc / (fc * f) - 1) > _tol(sc) for _, sc, fc in old):  # one constant factor must explain every old-basis day
        return None
    return f, (pts[k][0] if k < len(pts) else None)


SMALL_LOG = math.log(1.02)
SMALL_OVERLAP = 5
HOLE_DAYS = 60


def small_seam(stored: dict, fetched: list):
    """(2026-12-28, user ✅) the steps under 20 % that seam_from_overlap leaves alone: stock dividends (CBSH 1.05, VABK 1.08), spin-offs (FDX 1.226 is
    already over the line, APTV 1.155 is not). Same reading of the overlap, far tighter: the ratio must be ONE number on every old-basis day
    (0.2 % + cent rounding), on at least SMALL_OVERLAP days, and five times larger than that tolerance; the newer days must agree with the
    vendor to the same tolerance. Real moves, late prints and thin quotes differ from day to day and never pass. Returns (f, seam_date | None) or None."""
    pts = []
    for b in fetched or []:
        d = str(b.get("date", ""))[:10]; sc = stored.get(d)
        try:
            fc = float(b.get("close"))
        except (TypeError, ValueError):
            continue
        if sc and fc and sc > 0 and fc > 0:
            pts.append((d, sc / fc, .002 + .0051 / min(sc, fc)))
    pts.sort()
    k = len(pts)
    while k > 0 and abs(pts[k - 1][1] - 1) <= pts[k - 1][2]:
        k -= 1
    old = pts[:k]
    if len(old) < SMALL_OVERLAP:
        return None
    f = sorted(q for _, q, _ in old)[k // 2]
    lg = abs(math.log(f))
    if not SMALL_LOG <= lg < MIN_LOG or lg < 5 * max(t for *_, t in old) or any(abs(q / f - 1) > t for _, q, t in old):
        return None
    x = f if f > 1 else 1 / f                                                 # 1.0499 → 1.05
    if abs(x - round(x, 3)) < 4e-4:
        x = round(x, 3)
    return (x if f > 1 else 1 / x), (pts[k][0] if k < len(pts) else None)


def small_scope(conn, ticker: str, universe: str, seam_date: str) -> dict:
    """what a small rebase may touch: first_date = first bar after the last hole of > HOLE_DAYS (a reused symbol keeps its old company's prices),
    universe = only this one when another universe of the ticker stores other closes on the last days before the seam (OPAD, TJGC)"""
    d = [r[0] for r in conn.execute("SELECT DISTINCT CAST(date AS DATE) FROM bars WHERE ticker = ? AND date < CAST(? AS DATE) ORDER BY 1", [ticker, seam_date]).fetchall()]
    first = next((str(b) for a, b in zip(d[-2::-1], d[:0:-1]) if (b - a).days > HOLE_DAYS), None)
    since = str(d[-20] if len(d) >= 20 else d[0]) if d else "1900-01-01"
    odd = conn.execute("""SELECT count(*) FROM (SELECT date FROM bars WHERE ticker = ? AND date >= CAST(? AS DATE) AND date < CAST(? AS DATE)
                          GROUP BY date HAVING max(close) > min(close) * 1.005)""", [ticker, since, seam_date]).fetchone()[0]
    return {"first_date": first, "universe": universe if odd else None}


def snap_factor(f: float, tol: float = 0.03) -> float:
    """snap a measured factor to an exact split ratio n or 1/n (any integer n ≥ 2; 1:9, 1:13, 1:35 exist) when within tol;
    otherwise keep the measured value (3:2 = 1.5 and similar stay as measured)."""
    x = f if f >= 1 else 1 / f
    n = round(x)
    if n >= 2 and abs(x / n - 1) <= tol:
        return float(n) if f >= 1 else 1.0 / n
    return f


def record_factor(ticker: str, seam_date: str, f: float, ref_path: str | None = None, days: int = 5, tol: float = 0.08):
    """(2026-12-28) the exact ratio of a measured split: 1 / k of the ONE split on record within `days` of the seam when it lies within `tol`
    of the measured f, else None (the caller snaps to the nearest integer). The measurement comes from closes stored to the cent, so above
    ~15:1 the nearest integer was often the wrong one: ZBAO 48 (50), LABT 18 (17.5), JDZG 21 (20), SLXN 25 (24) left 3-5 % steps behind."""
    try:
        R = _record_frame(ref_path or REF_PATH)
        if R is None or R.empty:
            return None
        R = R[(R.ticker == str(ticker).upper()) & (R.k > 0)]
        d0 = date.fromisoformat(str(seam_date)[:10])
        ks = {float(k) for d, k in zip(R.d, R.k) if abs((date.fromisoformat(str(d)[:10]) - d0).days) <= days}
    except Exception:
        log.exception("record_factor: %s (non-fatal)", ticker)
        return None
    ks = [k for k in ks if abs(f * k - 1) <= tol]
    return 1.0 / ks[0] if len(ks) == 1 else None


def already_applied(conn, ticker: str, seam_date: str) -> bool:
    ensure_log(conn)
    return conn.execute("SELECT count(*) FROM split_rebase_log WHERE ticker = ? AND seam_date = CAST(? AS DATE)",
                        [ticker, seam_date]).fetchone()[0] > 0


def rebase(conn, ticker: str, seam_date: str, factor: float, source: str, measured: bool = False,
           first_date: str | None = None, universe: str | None = None) -> dict:
    """Divide prices / multiply volume of every row of `ticker` (all universes) dated BEFORE seam_date by `factor`
    (f = old / new basis), clear the forward labels that cross the seam, log it. Idempotent per (ticker, seam_date).

    measured=True (2026-12-27): the caller has just measured the step on the stored rows against the vendor's series, so a seam
    that is already in the log may be rebased AGAIN. Without it a wrong rebase could never be taken back: VRAX 12-14 (the vendor
    showed a 1:4 split that night and withdrew it) and LAB 12-07 stayed 4x / 0.5x although every later fetch disagreed.
    first_date: rows older than this are left alone (a reused symbol: PARA <= 2025-08 is Paramount, another company).
    universe: only this universe's rows (OPAD, TJGC: the nasdaq rows were on the old basis, the russell2k rows were right)."""
    ensure_log(conn)
    seam_date = str(seam_date)[:10]
    if not (factor and factor > 0) or abs(math.log(factor)) < 1e-6:
        return {"ticker": ticker, "skipped": "factor 1"}
    if not measured and already_applied(conn, ticker, seam_date):
        return {"ticker": ticker, "skipped": "already applied"}
    f = float(factor)
    sets = ", ".join(f"{c} = {c} / {f!r}" for c in PRICE_COLS)
    lo0 = str(first_date)[:10] if first_date else "1900-01-01"
    where = "WHERE ticker = ? AND date < CAST(? AS DATE) AND date >= CAST(? AS DATE)" + (" AND universe = ?" if universe else "")
    tail = [universe] if universe else []
    args = [ticker, seam_date, lo0] + tail
    n = conn.execute(f"SELECT count(*) FROM bars {where}", args).fetchone()[0]
    conn.execute(f"UPDATE bars SET {sets}, volume = CAST(round(volume * {f!r}) AS BIGINT) {where}", args)
    lo = max((date.fromisoformat(seam_date) - timedelta(days=LABEL_DAYS)).isoformat(), lo0)
    have = set(conn.execute("DESCRIBE bars").fetchdf()["column_name"])
    lab = [c for c in LABEL_COLS if c in have]
    nl = 0
    if lab:
        args = [ticker, seam_date, lo] + tail
        nl = conn.execute(f"SELECT count(*) FROM bars {where}", args).fetchone()[0]
        conn.execute(f"UPDATE bars SET {', '.join(c + ' = NULL' for c in lab)} {where}", args)
    conn.execute("INSERT INTO split_rebase_log VALUES (?, CAST(? AS DATE), ?, ?, ?, ?, ?)",
                 [ticker, seam_date, f, int(n), int(nl), source, datetime.now(timezone.utc).replace(tzinfo=None)])
    log.warning("split_rebase: %s seam %s factor %.6g → %d rows rebased, %d labels cleared (%s)", ticker, seam_date, f, n, nl, source)
    return {"ticker": ticker, "seam_date": seam_date, "factor": f, "rows": int(n), "labels_cleared": int(nl)}


def stored_gap(conn, ticker: str, seam_date: str, universe: str | None = None) -> float | None:
    """open on seam_date / close of the stored bar before it (one row per date) — the step a rebase must remove."""
    r = conn.execute(f"""WITH d AS (SELECT CAST(date AS DATE) d, any_value(open) o, any_value(close) c FROM bars
                                   WHERE ticker = ? {"AND universe = ?" if universe else ""} GROUP BY 1)
                        SELECT (SELECT o FROM d WHERE d = CAST(? AS DATE)),
                               (SELECT c FROM d WHERE d < CAST(? AS DATE) ORDER BY d DESC LIMIT 1)""",
                     [ticker] + ([universe] if universe else []) + [seam_date, seam_date]).fetchone()
    if not r or not r[0] or not r[1]:
        return None
    return float(r[0]) / float(r[1])


_DATA_DIR = __import__("os").path.join(__import__("os").path.dirname(__import__("os").path.dirname(__import__("os").path.dirname(
    __import__("os").path.abspath(__file__)))), "data")
REF_PATH = __import__("os").path.join(_DATA_DIR, "splits_record.parquet")      # every split (forward + reverse), k = from / to
REF_PATH_REVERSE = __import__("os").path.join(_DATA_DIR, "splits_reverse.parquet")  # fallback: reverse only (ticker, d, ratio)
REF_SEARCH_BARS = 3          # the step may sit up to 3 stored bars before/after the record date (APUS: vendor date 2 bars late)


def _record_frame(ref_path: str):
    import os
    import pandas as pd
    for p in ([ref_path] if ref_path else []) + ([REF_PATH_REVERSE] if ref_path == REF_PATH else []):
        if p and os.path.exists(p):
            R = pd.read_parquet(p)
            if "k" not in R.columns:
                R = R.rename(columns={"ratio": "k"})
            return R[["ticker", "d", "k"]]
    return None


def reference_seams(conn, tickers, lookback_days: int = 60, ref_path: str = REF_PATH) -> list:
    """Splits ON RECORD whose step is still in the store → [(ticker, seam_date, f = 1/k, stored gap g)].

    Record = Massive /v3/reference/splits via splits_update.py → data/splits_record.parquet (ticker, d = execution date,
    k = split_from / split_to: k > 1 reverse, k < 1 forward). A seam = a stored open/prev-close step g that is CLOSER TO k
    THAN TO 1 (|ln g − ln k| < 0.35·|ln k|; for reverse splits the 2026-12-07 rule 0.5 ≤ g/k ≤ 1.5 with g ≥ 1.5 also counts),
    searched on the stored bars within ±REF_SEARCH_BARS of the record date; the matching bar is the seam date.
    History: 2026-12-07 reverse-only version (WHLR / INM / RCT / YFOR — the overlap check misses two seams in one window, a name
    that stopped updating and sub-penny tails). 2026-12-13: it still missed forward splits (MNST 2:1, SNEX / RUSHA / RUSHB 3:2,
    CLBK 11:5 — the record held reverse splits only), a vendor date 2 bars late (APUS 1:10) and a record date with no stored bar
    (GIBO 1:25 on 06-29, first bar 06-30). tests/test_split_reference_seams.py."""
    R = _record_frame(ref_path)
    if R is None or R.empty:
        return []
    lo = (date.today() - timedelta(days=lookback_days)).isoformat()
    want = {str(t).upper() for t in tickers}
    R = R[(R.d >= lo) & (R.d <= date.today().isoformat()) & R.ticker.isin(want)]
    R = R[(R.k > 0) & (R.k.apply(lambda k: abs(math.log(k)) >= math.log(1.2)))]
    try:                                                             # read-only safe (no CREATE on a reader connection)
        done = {(t, str(d)[:10]) for t, d in conn.execute("SELECT ticker, seam_date FROM split_rebase_log").fetchall()}
    except Exception:
        done = set()
    out = []
    for r in R.drop_duplicates(["ticker", "d"]).itertuples():
        k = float(r.k); lk = math.log(k)
        if (r.ticker, r.d) in done:
            continue
        rows = conn.execute("""SELECT CAST(date AS DATE) d, any_value(open) o, any_value(close) c FROM bars
                               WHERE ticker = ? AND date BETWEEN CAST(? AS DATE) - INTERVAL 20 DAY AND CAST(? AS DATE) + INTERVAL 12 DAY
                               GROUP BY 1 ORDER BY 1""", [r.ticker, r.d, r.d]).fetchall()
        dates = [str(x[0])[:10] for x in rows]
        if len(dates) < 2:
            continue
        import bisect
        i0 = bisect.bisect_left(dates, r.d)                          # first stored bar on/after the record date
        best = None
        for i in range(max(1, i0 - REF_SEARCH_BARS), min(len(rows), i0 + REF_SEARCH_BARS + 1)):
            o, pc = rows[i][1], rows[i - 1][2]
            if not o or not pc:
                continue
            g = float(o) / float(pc); lg = math.log(g)
            near_k = abs(lg - lk) < 0.35 * abs(lk) or (k >= 2 and g >= 1.5 and 0.5 <= g / k <= 1.5)
            if near_k and (best is None or abs(lg - lk) < abs(math.log(best[1]) - lk)):
                best = (dates[i], g)
        if best is None or (r.ticker, best[0]) in done:
            continue
        seam_d, g = best
        if max_history_gap_days(conn, r.ticker, seam_d) > REUSED_GAP_DAYS:
            # rebase() has no lower bound: on a reused symbol it would rescale the OLD company too (PARA ≤ 2025-08 = Paramount)
            log.warning("reference_seams: %s %s k=%g skipped — stored history has a > %d-day hole (reused symbol?)",
                        r.ticker, seam_d, k, REUSED_GAP_DAYS)
            continue
        out.append((r.ticker, seam_d, 1.0 / k, g))
    return out


def confirm_with_fetch(stored: dict, fetched: list, seam_date: str, f: float, tol: float = 0.1):
    """Vendor check for a record seam (2026-12-13). `stored` {date: close} = app DB, `fetched` [{date, close}] = tonight's
    adjusted fetch (ONE basis). median(stored/fetched) before the seam ÷ after it = the stored step the fetch does not have.
    True  = that ratio ≈ f → the step exists only in the store → rebase.
    False = ratio ≈ 1 → the vendor's own adjusted series has the same step (a real move on the split date, or a vendor-level
            gap: HUBC 2023, PRFX 2024, IBG 2025, SXTP 2026 matched the record but the stitched frame showed the same step).
    None  = fewer than 2 overlapping days on a side, or neither → caller decides (strict record rule only)."""
    fc = {str(b.get("date", ""))[:10]: b.get("close") for b in (fetched or [])}
    pairs = [(d, float(c) / float(fc[d])) for d, c in (stored or {}).items() if c and fc.get(d)]
    bef = sorted(r for d, r in pairs if d < seam_date); aft = sorted(r for d, r in pairs if d >= seam_date)
    if len(bef) < 2 or len(aft) < 2:
        return None
    med = lambda v: v[len(v) // 2] if len(v) % 2 else (v[len(v) // 2 - 1] + v[len(v) // 2]) / 2
    step = math.log(med(bef) / med(aft))
    if abs(step - math.log(f)) < tol:
        return True
    if abs(step) < tol:
        return False
    return None


def strict_record_match(g: float, f: float) -> bool:
    """g = stored step, k = 1/f: closer to k than to 1 by the 0.35·|ln k| margin (without the looser 2026-12-07 g/k rule)."""
    lk = -math.log(f)
    return abs(math.log(g) - lk) < 0.35 * abs(lk)


REUSED_GAP_DAYS = 90


def max_history_gap_days(conn, ticker: str, before: str) -> int:
    """Largest calendar hole between consecutive stored dates of `ticker` before `before` (0 when < 2 dates)."""
    r = conn.execute("""WITH d AS (SELECT DISTINCT CAST(date AS DATE) d FROM bars WHERE ticker = ? AND date < CAST(? AS DATE))
                        SELECT max(d - lag_d) FROM (SELECT d, lag(d) OVER (ORDER BY d) lag_d FROM d)""",
                     [ticker, str(before)[:10]]).fetchone()
    return int(r[0]) if r and r[0] is not None else 0


def repair_from_csv(conn, path: str, source: str = "split_seam_audit_1d") -> dict:
    """One-time repair. CSV columns ticker, date (first bar on the new basis), factor (old / new basis) and expect_gap (the
    REAL open/prev-close move that day on one basis — from the research stitched frame; 1.0 when unknown). Seams are applied
    newest first; each is re-checked on the stored bars right before it is applied (stored gap × factor must be within 7 % of
    expect_gap), so a seam fixed in the meantime — or a real gap mislabelled — is skipped, never rebased twice.
    Optional columns (2026-12-27): measured = 1 → factor and expect_gap come from the vendor's own series, the seam may already
    be in the log (taking back a wrong rebase); first_date = leave older rows alone (reused symbol);
    universe = only that universe's rows."""
    import pandas as pd
    S = pd.read_csv(path).drop_duplicates(["ticker", "date"]).sort_values("date", ascending=False)
    done, skipped = [], []
    for r in S.itertuples():
        f = float(r.factor)
        eg = float(getattr(r, "expect_gap", 1.0) or 1.0)
        txt = lambda k: v if isinstance(v := getattr(r, k, None), str) and v else None          # empty CSV cell = NaN
        g = stored_gap(conn, r.ticker, r.date, txt("universe"))
        if g is None:
            skipped.append((r.ticker, r.date, "no bars")); continue
        if abs(g * f / eg - 1) > 0.07:
            skipped.append((r.ticker, r.date, f"step gone or factor off (stored gap {g:.4f}, f {f:.4g}, real {eg:.4f})")); continue
        out = rebase(conn, r.ticker, r.date, f, source, measured=str(getattr(r, "measured", 0)) in ("1", "1.0", "True"),
                     first_date=txt("first_date"), universe=txt("universe"))
        if out.get("skipped"):
            skipped.append((r.ticker, r.date, out["skipped"]))
        else:
            done.append(out)
    return {"rebased": done, "skipped": skipped}
