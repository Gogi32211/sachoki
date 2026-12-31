"""brain/dossier.py — 📗 the per-candidate context dossier for Brain-FULL (2026-10-24, user: "давай").

One dict per ticker, built only from the app's own surfaces (the backend on :8080 and the Brain's bar states):
  news      /api/dashboard/ticker-news/{T}   — classified events (EARNINGS, MERGER, OFFERING, DOWNGRADE, …) + headlines
  insider   /api/journal/insider/marks/{T}   — open-market Form 4 BUYS (last 180 days; cached per ticker, older ones cut here)
  intel     /api/company-intel/{T}           — SEC profile + supplier / customer graph (no quotes)
  sector    data/sector_map.json + the Brain's own state (RS vs sector, leader-in-laggard)
  state     brain.live._bar_states            — ⚖️ ev_n, ⚖️W prev week, ↺ weekly repeat, earnings distance, MTF echo
Validated weights live in brain/gates.py; NOTHING here is a validated signal (news / intel / insider: unmeasured, the
insider forward read is 2027-06-01). FULL may use it to decide; STRICT never sees it.
"""
from __future__ import annotations

import datetime as _dt
import json
import os
import urllib.request

BASE = os.environ.get("SACHOKI_API", "http://127.0.0.1:8080")
_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _get(path: str, timeout: float = 60.0):
    try:
        with urllib.request.urlopen(BASE + path, timeout=timeout) as r:
            return json.loads(r.read().decode())
    except Exception as e:                       # a missing source is recorded, never fatal
        return {"error": str(e)[:160]}


def _news(tk: str) -> dict:
    d = _get(f"/api/dashboard/ticker-news/{tk}")
    if "error" in d and "items" not in d:
        return d
    # the app's feed names the publish time `published_at` (2026-11-30: the dossier read other keys, so every date was ""
    # and 2024 headlines read as current news)
    items = [{"date": str(i.get("published_at") or i.get("published_utc") or i.get("published") or i.get("date") or "")[:10],
              "headline": (i.get("headline") or i.get("title") or "")[:160],
              "source": i.get("publisher") or i.get("source") or ""} for i in (d.get("items") or [])[:8]]
    today = _dt.date.today()
    for it in items:                             # age in days, so a stale headline cannot pass for today's news
        try:
            it["age_d"] = (today - _dt.date.fromisoformat(it["date"])).days
        except ValueError:
            it["age_d"] = None
    return {"events": [{"type": e.get("event_type"), "risk": e.get("risk_level"), "when": e.get("urgency"), "label": e.get("label")}
                       for e in (d.get("news_events") or [])],
            "latest_at": d.get("latest_news_at"), "headlines": items}


INSIDER_DAYS = 180


def _insider(tk: str, today: _dt.date | None = None) -> dict:
    d = _get(f"/api/journal/insider/marks/{tk}?ensure=true&lookback_days=180", timeout=90)
    # lookback_days only bounds what the endpoint FETCHES; `marks` is everything it has cached (2026-12-31: CHD showed
    # "3 buys in 180 days", all from August 2025), so the window is applied here. buys_180d counts days with a buy.
    today = today or _dt.date.today()
    recent, older = [], None
    for m in d.get("marks") or []:
        try:
            age = (today - _dt.date.fromisoformat(str(m.get("date"))[:10])).days
        except ValueError:
            continue                             # an undated buy cannot be called recent
        if 0 <= age <= INSIDER_DAYS:
            recent.append({**m, "age_d": age})
        elif age > INSIDER_DAYS:
            older = max(older or "", str(m["date"])[:10])
    return {"buys_180d": len(recent), "recent": recent[-5:], "last_older_buy": older,
            **({"error": d["error"]} if d.get("error") else {})}


def _intel(tk: str) -> dict:
    d = _get(f"/api/company-intel/{tk}?include_quotes=false", timeout=90)
    if not d.get("ok"):
        return {"error": d.get("error") or d.get("detail") or "no intel"}
    p = d.get("profile") or {}
    edges = d.get("edges") or []
    rel = {}
    for e in edges:
        rel.setdefault(e.get("rel_type") or "?", []).append(e.get("src") if e.get("dst") == tk else e.get("dst"))
    return {"name": p.get("name"), "industry": p.get("sic_description"),
            "links": {k: sorted(set(v))[:8] for k, v in rel.items()}, "n_links": len(edges),
            "risk": d.get("risk") or d.get("risk_block")}


def _sector_map() -> dict:
    try:
        with open(os.path.join(_ROOT, "data", "sector_map.json")) as f:
            m = json.load(f)
        return m.get("map", m) if isinstance(m, dict) else {}
    except Exception:
        return {}


STATE_KEYS = ("ev_n", "evw_prev", "wk_repeat", "days_since_report", "rs_intact", "lead_in_lag", "mtf_echo",
              "h1_dr", "no_vol_event", "gex_net", "month")


import re as _re

_RESULT_RX = _re.compile(r"\b(?:Q[1-4]|quarter(?:ly)?|fiscal)\b.*\b(?:earnings|results|revenue|sales|EPS)\b"
                         r"|\b(?:earnings|EPS)\b.*\b(?:beat|beats|miss|misses|surpass\w*|top\w*|lag\w*)\b"
                         r"|\breports?\b.*\bQ[1-4]\b", _re.I)
_NOT_RESULT_RX = _re.compile(r"\b(?:preview|ahead of|to report|will report|what to expect|expected|set to|earnings call date|"
                             r"scheduled|upcoming|before (?:the )?(?:report|earnings)|"
                             r"since (?:the |its )?(?:last |latest |[\w-]+ (?:20\d\d )?)?earnings|"      # "Up 4 % since last earnings report" = a look back
                             r"estimates? (?:southbound|northbound|moving|revis\w*|cut|rais\w*|ris\w*|fall\w*))\b", _re.I)
# 2026-12-14 (routine): a first name word shared by many companies ("Canadian" National vs Pacific) needs the second word too
_GENERIC_NAME = {"canadian", "american", "united", "first", "national", "general", "international", "global", "western", "eastern",
                 "northern", "southern", "central", "pacific", "atlantic", "royal", "bank", "banco", "china", "great", "home",
                 "summit", "premier", "universal", "liberty", "capital", "community", "citizens", "southwest", "northwest"}


def report_headline_age(tk: str, headlines: list[dict], name: str | None = None) -> int | None:
    """Days since the newest headline that reads like this company's OWN quarterly result (a beat / miss / Q3 results line
    naming "(TK)" or the company's first name word). 2026-12-04 (routine): the 📅 feed carries filing dates, so a report
    released after the weekly refresh is invisible below REPORT_DUE_D too (VEEV reported 12-03, feed's last date 11-06 →
    the dossier read 27 d). Report-only cross-check for FULL; the gate keeps the feed value."""
    parts = [w.strip(",.").lower() for w in (name or "").split()]
    word = parts[0] if parts else ""
    if word in _GENERIC_NAME:
        word = " ".join(parts[:2]) if len(parts) > 1 else ""
    best = None
    for h in headlines or []:
        txt, age = h.get("headline") or "", h.get("age_d")
        if age is None or age < 0 or not _RESULT_RX.search(txt) or _NOT_RESULT_RX.search(txt):
            continue
        if f"({tk})".lower() not in txt.lower() and not (len(word) > 3 and _re.search(rf"\b{_re.escape(word)}", txt, _re.I)):
            continue
        best = age if best is None else min(best, age)
    return best


def build_many(tickers: list[str]) -> dict:
    """{ticker: dossier}. Loads the Brain's bar states once for all tickers."""
    states = {}
    try:
        from .live import _bar_states
        states = _bar_states(list(tickers))
    except Exception as e:
        states = {"_error": str(e)[:160]}
    try:                                     # 🕳️ frame coverage (report-only, 2026-12-07): share of the last 60 sessions in the $3M frame
        from .live import frame_coverage
        cov = frame_coverage(list(tickers))
    except Exception:
        cov = {}
    smap = _sector_map()
    out = {}
    for tk in tickers:
        st = states.get(tk, {}) if isinstance(states, dict) else {}
        sec = smap.get(tk)
        out[tk] = {"ticker": tk,
                   "sector": sec if isinstance(sec, str) else (sec or {}).get("sector") if isinstance(sec, dict) else None,
                   "state": {k: st.get(k) for k in STATE_KEYS if k in st},
                   "news": _news(tk), "insider": _insider(tk), "intel": _intel(tk)}
        if tk in cov:
            out[tk]["state"]["frame_cov"] = cov[tk]
            if cov[tk] < 0.9:
                out[tk]["state"]["frame_note"] = (f"only {int(round(cov[tk] * 60))} of the last 60 sessions clear the $3M/day frame "
                                                  "floor: RS, EMA and other gate states ride a gappy series"
                                                  + (" — no gate state at all (< 60 kept bars)" if not out[tk]["state"].get("ev_n") and cov[tk] < 0.5 else ""))
        # 📅 headline cross-check: a result headline newer than the feed's report date = the feed missed this report
        try:
            rh = report_headline_age(tk, out[tk]["news"].get("headlines") or [], (out[tk]["intel"] or {}).get("name"))
            dsr = out[tk]["state"].get("days_since_report")
            if rh is not None and (dsr is None or rh < dsr):
                out[tk]["state"]["report_headline_d"] = rh
                out[tk]["state"]["report_note"] = (f"result headline {rh} d old; feed says {dsr} d" if dsr is not None
                                                   else f"result headline {rh} d old; feed has no date")
        except Exception:
            pass
    return out
