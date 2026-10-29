"""📈 E1 — earnings reaction drift row (EARN_E123_V1, research_out/earn_e123_v1; SUPPORTED 2026-10-29, user: "E1 chamatebi
superchart-shi rogorc rigi").

E1 = an earnings reaction session R (8-K item 2.02, HIGH timing) whose excess return over SPY is ≥ 2.95 ATR
(AR = (close_R / close_prev − 1 − SPY's return over the same two sessions) / ATR%_prev; 2.95 = the MINE p90, frozen), on a
liquid bar (close ≥ 8, close × avg_vol_20d ≥ 3 M). Measured action: buy the NEXT open, Book exit (15 % stop, ATR×12 trail,
60 bars). Sealed result: +1.46 pp vs the matched opportunity set, 11/11 years 2013-23; HOLDOUT 2024-26 +0.41 (compressed);
a same-size shock WITHOUT a report is −0.66. State (STATE_ENGINE_V1) does not condition it (0/16). Display layer —
no Brain wiring (the user's decision).

Chips: E1 (qualifying reaction day) · ER (any other earnings reaction day, with its AR — context, no edge of its own).

Events:
  · ≤ 2026-10-28: the research table research_out/earn_stage0_v1/data/earn_timing.parquet (HIGH class: acceptance clock +
    release-text cue + lag check), prod series; hist series of the same CIK for the prod DB's earlier years.
  · after that, live (nightly, build()): EDGAR daily form index → 8-K filers of the prod universe → their submissions JSON →
    8-K (not /A) with item 2.02. Simplified HIGH rule = the research's acceptance-clock path: release date = the 8-K
    reportDate, lag 0 (accepted the same session); accepted < 09:30 ET → R = that session, ≥ 16:00 ET → R = the next
    session; intraday / date-only / lag ≥ 1 → not HIGH → no chip. (The research's text-cue path is not run live.)
  · one event per ticker within 5 days (the first).
Store: data/e1_events.parquet (ticker, d = R, ar, liq, sess, e1, acc, src). Raw live filings: data/e1_sec_live.parquet.
IMPORT-SAFE: network only inside build() / __main__."""
import os
import time
import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DB = os.path.join(ROOT, "data", "studio_analytics.duckdb")
STORE = os.path.join(ROOT, "data", "e1_events.parquet")
LIVE = os.path.join(ROOT, "data", "e1_sec_live.parquet")
TIMING = os.path.join(ROOT, "research_out", "earn_stage0_v1", "data", "earn_timing.parquet")
AR_CUT = 2.9523          # EARN_E123_V1 MINE p90 (RESULT.json cuts.AR_p90)
RESEARCH_LAST = "2026-10-28"
UA = {"User-Agent": "sachoki-desktop research demetrashviligoga@gmail.com"}


# ── live SEC pull ───────────────────────────────────────────────────────────
def _fetch_live(days: int = 12) -> pd.DataFrame:
    import requests
    s = requests.Session(); s.headers.update(UA)
    import duckdb
    con = duckdb.connect(DB, read_only=True)
    tks = {r[0] for r in con.execute("SELECT DISTINCT ticker FROM bars WHERE universe <> 'index'").fetchall()}
    con.close()
    r = s.get("https://www.sec.gov/files/company_tickers.json", timeout=30); r.raise_for_status()
    c2t = {}
    for v in r.json().values():
        t = str(v["ticker"]).upper().replace("-", ".")
        if t in tks: c2t.setdefault(int(v["cik_str"]), t)
    ciks = set()
    today = pd.Timestamp.now(tz="America/New_York").normalize().tz_localize(None)
    for k in range(days):
        d = today - pd.Timedelta(days=k)
        if d.weekday() >= 5: continue
        url = f"https://www.sec.gov/Archives/edgar/daily-index/{d.year}/QTR{(d.month - 1) // 3 + 1}/form.{d:%Y%m%d}.idx"
        try:
            rr = s.get(url, timeout=30)
            if rr.status_code != 200: continue
            for line in rr.text.splitlines():
                if line.startswith("8-K ") and not line.startswith("8-K/A"):
                    tok = line.split()
                    if len(tok) >= 4 and tok[-3].isdigit(): ciks.add(int(tok[-3]))
        except Exception:
            continue
        time.sleep(0.15)
    start = (today - pd.Timedelta(days=days)).strftime("%Y-%m-%d"); rows = []
    for cik in sorted(ciks & set(c2t)):
        try:
            rr = s.get(f"https://data.sec.gov/submissions/CIK{cik:010d}.json", timeout=30)
            if rr.status_code != 200: continue
            rec = rr.json().get("filings", {}).get("recent", {})
            for f, fd, acc, it, rd, an in zip(rec.get("form", []), rec.get("filingDate", []), rec.get("acceptanceDateTime", []),
                                              rec.get("items", []), rec.get("reportDate", []), rec.get("accessionNumber", [])):
                if f == "8-K" and fd >= start and "2.02" in (it or ""):
                    rows.append((c2t[cik], f"{cik:010d}", an, acc, rd, fd))
        except Exception:
            pass
        time.sleep(0.12)
    return pd.DataFrame(rows, columns=["ticker", "cik", "accessionNumber", "acceptanceDateTime", "reportDate", "filingDate"])


def _live_events(cal: np.ndarray) -> pd.DataFrame:
    """raw live filings (accumulated) → HIGH events by the acceptance-clock rule; R only when the calendar has it."""
    if not os.path.exists(LIVE): return pd.DataFrame(columns=["ticker", "cik", "acc", "R", "sess"])
    L = pd.read_parquet(LIVE)
    a = pd.to_datetime(L.acceptanceDateTime, utc=True, errors="coerce").dt.tz_convert("America/New_York")
    hm = a.dt.hour * 60 + a.dt.minute; ad = a.dt.strftime("%Y-%m-%d").fillna("").to_numpy()
    sess = np.select([a.isna() | (hm == 0), hm < 570, hm >= 960], ["DATE_ONLY", "BMO", "AMC"], "INTRADAY")
    so = lambda d: np.searchsorted(cal, d, side="left"); nx = lambda d: np.searchsorted(cal, d, side="right")
    rd = L.reportDate.fillna("").astype(str).to_numpy()
    lag0 = (rd != "") & (so(rd) == so(ad))
    ri = np.where(sess == "AMC", nx(ad), so(ad))
    ok = np.isin(sess, ["BMO", "AMC"]) & lag0 & (ri < len(cal))
    out = pd.DataFrame({"ticker": L.ticker, "cik": L.cik, "acc": L.accessionNumber, "sess": sess})
    out["R"] = np.where(ok, cal[np.minimum(ri, len(cal) - 1)], None)
    return out[ok].reset_index(drop=True)


# ── store build ─────────────────────────────────────────────────────────────
def build(fetch: bool = True) -> dict:
    import duckdb
    from studio.db import UNIVERSE_PRIORITY_SQL as UPS
    if fetch:
        try:
            new = _fetch_live()
            old = pd.read_parquet(LIVE) if os.path.exists(LIVE) else new.iloc[:0]
            allf = pd.concat([old, new]).drop_duplicates("accessionNumber", keep="last")
            allf.to_parquet(LIVE + ".tmp", index=False); os.replace(LIVE + ".tmp", LIVE)
            print(f"live 8-K 2.02 filings: {len(new)} fetched, {len(allf)} kept", flush=True)
        except Exception as e:
            print(f"⚠ live SEC pull failed: {e} (research + earlier live events kept)", flush=True)
    con = duckdb.connect(DB, read_only=True)
    cal = np.array(sorted(r[0] for r in con.execute("SELECT DISTINCT CAST(date AS VARCHAR)[:10] FROM bars").fetchall()))
    # research events: prod series + hist series of the same CIK (earlier years of the prod DB)
    E = pd.read_parquet(TIMING, columns=["series", "db", "cik", "accessionNumber", "timing_class", "timing_rule", "reaction_session"])
    E = E[E.timing_class == "HIGH"]
    prod = E[E.db == "prod"]; pc = prod.groupby("series").cik.agg(set).to_dict()
    hist = E[(E.db == "hist") & E.series.isin(pc) & (E.reaction_session >= cal[0])]
    hist = hist[[c in pc.get(s, set()) for s, c in zip(hist.series, hist.cik)]]
    R = pd.concat([prod, hist])
    R = pd.DataFrame({"ticker": R.series, "cik": R.cik.astype(str).str.zfill(10), "acc": R.accessionNumber, "R": R.reaction_session,
                      "sess": np.where(R.timing_rule.str.contains("BMO"), "BMO", np.where(R.timing_rule.str.contains("AMC"), "AMC", "cue")),
                      "src": "research"})
    lv = _live_events(cal).assign(src="live")   # research events win on the same accession or within 5 days
    ev = pd.concat([R, lv[~lv.acc.isin(R.acc)]], ignore_index=True).dropna(subset=["R"]).sort_values(["ticker", "R"])
    gap = pd.to_datetime(ev.R).groupby(ev.ticker).diff().dt.days
    ev = ev[gap.isna() | (gap > 5)].drop_duplicates(["ticker", "R"]).reset_index(drop=True)
    con.register("ev", ev[["ticker", "R"]])
    X = con.execute(f"""
        WITH b AS (SELECT ticker, CAST(date AS VARCHAR)[:10] d, close, atr_14, avg_vol_20d FROM bars
                   WHERE universe <> 'index' AND ticker IN (SELECT DISTINCT ticker FROM ev)
                   QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {UPS}) = 1),
             x AS (SELECT *, lag(close) OVER w pc, lag(atr_14) OVER w patr, lag(d) OVER w pd FROM b WINDOW w AS (PARTITION BY ticker ORDER BY d)),
             s AS (SELECT CAST(date AS VARCHAR)[:10] d, any_value(close) c FROM bars WHERE ticker = 'SPY' GROUP BY 1)
        SELECT x.ticker, x.d, x.close, x.pc, x.patr, x.avg_vol_20d, s1.c spy, s0.c spy_prev
        FROM x JOIN ev ON x.ticker = ev.ticker AND x.d = ev.R
        LEFT JOIN s s1 ON s1.d = x.d LEFT JOIN s s0 ON s0.d = x.pd""").fetchdf()
    con.close()
    X["ar"] = (X.close / X.pc - 1 - (X.spy / X.spy_prev - 1)) / (X.patr / X.pc)
    X["liq"] = (X.close >= 8) & (X.close * X.avg_vol_20d >= 3e6)
    out = ev.merge(X[["ticker", "d", "ar", "liq"]], left_on=["ticker", "R"], right_on=["ticker", "d"], how="inner").drop(columns=["R"])
    out = out[np.isfinite(out.ar)]
    out["e1"] = out.liq & (out.ar >= AR_CUT); out["ar"] = out.ar.round(2)
    out = out[["ticker", "d", "ar", "liq", "sess", "e1", "acc", "src"]].sort_values(["ticker", "d"])
    out.to_parquet(STORE + ".tmp", index=False); os.replace(STORE + ".tmp", STORE)
    res = {"events": int(len(out)), "e1": int(out.e1.sum()), "live_events": int((out.src == "live").sum()), "last": str(out.d.max())}
    print("E1 store", res, flush=True)
    return res


# ── read side ───────────────────────────────────────────────────────────────
_C: list = [None, {}]          # [mtime, {ticker: {d: (code, ar, sess)}}] — reloaded whenever the store file changes


def _map() -> dict:
    try:
        mt = os.path.getmtime(STORE)
    except OSError:
        return {}
    if _C[0] != mt:
        S = pd.read_parquet(STORE); m: dict = {}
        for t, d, ar, sess, e1 in zip(S.ticker, S.d, S.ar, S.sess, S.e1):
            m.setdefault(str(t).upper(), {})[str(d)[:10]] = ("E1" if e1 else "ER", float(ar), str(sess))
        _C[0], _C[1] = mt, m
    return _C[1]


def attach_bars(result: list, ticker: str) -> None:
    """Adds `e1` (['E1'] or ['ER']), `e1_ar`, `e1_sess` to the bars of /api/bar_signals (tf=1d)."""
    m = _map().get(ticker.upper())
    if not m: return
    for b in result:
        e = m.get(str(b.get("date"))[:10])
        if e:
            b["e1"] = [e[0]]; b["e1_ar"] = e[1]; b["e1_sess"] = e[2]


if __name__ == "__main__":
    import sys
    build(fetch="--no-fetch" not in sys.argv)
