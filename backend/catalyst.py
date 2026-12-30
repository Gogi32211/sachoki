"""Why is it moving + how much is it discussed (2026-12-30, user "ki, daiwye ufaso nawilit"). Display only, nothing here is a signal.

Four sources, each with its own time (all times New York):
  halts   Nasdaq trade-halt feed (all US exchanges), every 5 min 04:00-20:00 ET
  news    one Massive request for every headline since the previous close, every 15 min; only the company's own release and
          "Why X stock jumped today" articles count as a reason: law-firm adverts, lists and Zacks / Fool pieces do not
  sec     filings.parquet of the nightly SEC step, so today's filings appear after the night
  buzz    ApeWisdom: mentions on Reddit in the last 24 h, every 30 min, day and night. Counts only, not positive / negative
A volatility pause (LUDP) is the result of a move and not its reason: it is shown, but the row still reads "no reason seen".
Every poll is appended to data/catalyst/*.jsonl: no history of mentions can be bought, so it starts on 2026-12-30."""
import datetime as dt, json, logging, os, re, threading, time
import xml.etree.ElementTree as ET
from zoneinfo import ZoneInfo

log = logging.getLogger("catalyst")
NY = ZoneInfo("America/New_York")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DIR = os.path.join(ROOT, "data", "catalyst")
FILINGS = "/Volumes/QUANT_RESEARCH/source_data/research_features/sec_events/filings.parquet"
SEGMENTS = "/Volumes/QUANT_RESEARCH/source_data/research_features/sec_events/segments.parquet"
UA = {"User-Agent": "Mozilla/5.0 (compatible; rss-reader)"}
_LOCK = threading.RLock()
_POLL = threading.Lock()
S = {"halts": [], "halts_ts": None, "news": [], "news_ts": None, "news_from": None, "buzz": {}, "buzz_ts": None, "loaded": False}
_C = {}

# ── words ──────────────────────────────────────────────────────────────────────────────────────────────────────────────
HALT = {"LUDP": "პაუზა მკვეთრი მოძრაობის გამო", "LUDS": "პაუზა მკვეთრი მოძრაობის გამო", "M": "პაუზა მკვეთრი მოძრაობის გამო", "T5": "პაუზა მკვეთრი მოძრაობის გამო",
        "T1": "შეჩერდა: ელოდება სიახლეს", "T2": "შეჩერდა: სიახლე გამოვიდა", "T3": "შეჩერდა: სიახლე გამოვიდა", "T12": "შეჩერდა: ბირჟა დამატებით ინფორმაციას ითხოვს",
        "H10": "SEC-მა შეაჩერა ვაჭრობა", "H4": "შეჩერდა: ბირჟის მოთხოვნებს არ აკმაყოფილებს", "H9": "შეჩერდა: ანგარიშები დაგვიანებულია", "D": "ბირჟიდან მოხსნა",
        "M1": "შეჩერდა: კორპორატიული ცვლილება"}
HALT_REASON = {"T1", "T2", "T3", "T12", "H10", "H4", "H9", "D", "M1"}
ITEMS = [(4, "ფინანსური შედეგები"), (1, "მნიშვნელოვანი ხელშეკრულება"), (256, "შეძენა ან გაყიდვა დასრულდა"), (2, "ხელშეკრულება შეწყდა"), (16, "ახალი აქციების კერძო გაყიდვა"),
         (8, "ბირჟის გაფრთხილება"), (128, "მნიშვნელოვანი მოვლენა"), (64, "ინფორმაცია ინვესტორებს"), (512, "ხელმძღვანელობის ცვლილება"), (32, "წესდების ცვლილება")]
FORMS = [(r"^6-K", "უცხოური კომპანიის შეტყობინება"), (r"^424B", "აქციების გამოშვების პროსპექტი"), (r"^(S-1|F-1)", "აქციების გამოშვების რეგისტრაცია"),
         (r"^(S-3|F-3)", "შესაძლო გამოშვების რეგისტრაცია"), (r"^(S-4|F-4|425)", "შერწყმის საბუთი"), (r"^(10-Q)", "კვარტალური ანგარიში"),
         (r"^(10-K|20-F|40-F)", "წლიური ანგარიში"), (r"^NT ", "ანგარიში იგვიანებს"), (r"^(25-NSE|15-1)", "ბირჟიდან მოხსნა")]
LAWYERS = re.compile(r"class action|law firm|\bLLP\b|\bLLC (is|remind|invest)|lead plaintiff|investor (alert|counsel|notice|deadline)|deadline alert|shareholder alert|investigat\w* .*(claims|fair)|"
                     r"pomerantz|\brosen\b|halper sadeh|kahn swick|kuehn law|bragar|robbins|kaplan fox|levi & korsinsky|\brgrd\b|recover (their |your )?loss|who lost money|harmed .* investors|form 8\.3|form 8\.5", re.I)
WIRES = re.compile(r"globenewswire|pr ?newswire|business ?wire|access ?(wire|newswire)|newsfile|eqs", re.I)
MOVED = r"soar|surg|jump|rocket|rally|rall|ris|gain|climb|pop|spik|up |plung|plummet|crash|tumbl|sink|sank|slump|drop|fall|fell|down |dip|slid|took a hit|topped|beat the market"
WHY = re.compile(rf"^why\b.*\b(stock|shares?)\b.*({MOVED})|\b(stock|shares)\b.*\b({MOVED})\w*.*\b(today|this week|monday|tuesday|wednesday|thursday|friday)\b", re.I)
FORECAST = re.compile(r"could|might|will|top (momentum|growth|value)|long[- ]term|20(2[7-9]|3\d)", re.I)      # an opinion about later, not the reason of today's move
GENERIC = {"the", "first", "american", "global", "new", "national", "united", "general", "one", "applied", "advanced", "international", "super", "energy", "capital", "inc", "corp"}
# words that posts use for something else (option expiry, shorthand): their counts are shown with "?" and left out of the sector sums
NOT_A_TICKER = {"DTE", "CD", "IT", "ALL", "ON", "SO", "A", "GOOD", "FOR", "ANY", "NOW", "OPEN", "REAL", "HAS", "ARE", "CAN", "BE", "OR", "OUT", "SEE", "GO", "EDGE", "LOW", "BIG", "LOVE", "PLAY", "RUN",
                "EOD", "ATH", "ITM", "OTM", "IRA", "EV", "PM", "AM", "UK", "US", "EU", "CEO", "IPO", "DD", "IMO", "TA", "FAST", "CASH", "HOPE", "NEXT", "WELL", "TURN", "MAIN", "BACK", "COST", "PAY", "STAY",
                "DOW", "TECH", "NYT", "CPA", "ET", "HR", "TP", "PR", "SMA", "LTC", "AGI", "IP", "GLP", "DNA", "CC", "SL", "PT", "AH", "RH", "MA", "PE", "FCF", "ROI", "API", "GDP", "CPI", "SEC", "FED", "GPU", "LLM"}


# ── time ───────────────────────────────────────────────────────────────────────────────────────────────────────────────
def window(now=None):
    """(session date, start): the latest NYSE session up to today and the close of the session before it. Everything after that close can explain the session."""
    import exchange_calendars as xc
    cal = _C.setdefault("cal", xc.get_calendar("XNYS"))
    now = now or dt.datetime.now(NY)
    s = cal.date_to_session(now.date().isoformat(), direction="previous")
    return str(s)[:10], cal.session_close(cal.previous_session(s)).tz_convert(NY).to_pydatetime()


def _iso(t):
    return t.astimezone(NY).strftime("%Y-%m-%d %H:%M")


# ── sources ────────────────────────────────────────────────────────────────────────────────────────────────────────────
def parse_halts(xml: bytes) -> list:
    out = []
    for it in ET.fromstring(xml).iter("item"):
        f = {c.tag.split("}")[-1]: (c.text or "").strip() for c in it}
        try:
            t = dt.datetime.strptime(f["HaltDate"] + " " + f["HaltTime"].split(".")[0], "%m/%d/%Y %H:%M:%S")
        except (KeyError, ValueError):
            continue
        out.append({"s": f.get("IssueSymbol", "").upper(), "t": t.strftime("%Y-%m-%d %H:%M:%S"), "c": f.get("ReasonCode", ""),
                    "r": f.get("ResumptionTradeTime", "")[:5]})
    return out


def _names():
    if time.time() - _C.get("names_ts", 0) > 86400:
        try:
            from ai_journal.db import get_journal_conn
            with get_journal_conn() as j:
                _C["names"] = {r[0]: r[1] or "" for r in j.execute("SELECT ticker,name FROM ticker_meta").fetchall()}
        except Exception as e:
            log.warning("catalyst: company names unavailable: %s", e)
            _C.setdefault("names", {})
        _C["names_ts"] = time.time()
    return _C["names"]


def about(ticker, name, title, text) -> bool:
    """The feed tags a release with peers and customers too ("electric suitcase" → AAPL): keep it only when the headline names the company or the text gives its own listing."""
    if re.search(rf"(nasdaq|nyse|amex|otc)[^():]{{0,20}}:\s*{re.escape(ticker)}\b", f"{title} {text}", re.I) or re.search(rf"\({re.escape(ticker)}\)", title):
        return True
    words = [w for w in re.findall(r"[A-Za-z0-9&']+", name or "") if len(w) > 2 and w.lower() not in GENERIC]
    return bool(words) and re.search(rf"\b{re.escape(words[0])}\b", title, re.I) is not None


def read_news(results: list, names: dict) -> list:
    """[{s, t, x, p, why, u}] — one entry per (ticker, headline); why = a possible reason, not just an article."""
    out, seen = [], set()
    for n in results:
        title, text, pub = n.get("title") or "", n.get("description") or "", (n.get("publisher") or {}).get("name", "")
        if LAWYERS.search(title):
            continue
        t = _iso(dt.datetime.fromisoformat(n["published_utc"].replace("Z", "+00:00")))
        wire, why = WIRES.search(pub) is not None, WHY.search(title) is not None and not FORECAST.search(title) and "Zacks" not in pub
        for s in n.get("tickers") or []:
            if (s, title) in seen or not about(s, names.get(s, ""), title, text if wire else ""):
                continue
            seen.add((s, title))
            out.append({"s": s, "t": t, "x": title[:200], "p": pub, "why": bool(wire or why), "u": n.get("article_url") or ""})
    return out


def _get(url, **kw):
    import requests
    r = requests.get(url, headers=UA, timeout=(5, 20), **kw)
    r.raise_for_status()
    return r


def fetch_news(start):
    from data_polygon import _BASE
    from secrets_env import massive_key
    key = massive_key()
    if not key:
        raise RuntimeError("no Massive key")
    res, url = [], f"{_BASE}/v2/reference/news"
    par = {"published_utc.gte": start.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "limit": 1000, "order": "desc", "sort": "published_utc"}
    for _ in range(5):                                                         # a long weekend fits in five pages
        try:
            d = _get(url, params={**par, "apiKey": key}).json()
        except Exception as e:
            raise RuntimeError(f"news request failed: {type(e).__name__}") from None     # the message of requests carries the key
        res += d.get("results") or []
        if not d.get("next_url"):
            break
        url, par = d["next_url"], {}
    return res


def fetch_buzz() -> dict:
    """{ticker: [mentions, mentions 24 h ago or None, rank]}; raises when a page is missing: half a list would read as a fall everywhere."""
    out, page, pages = {}, 1, 1
    while page <= pages:
        d = _get(f"https://apewisdom.io/api/v1.0/filter/all-stocks/page/{page}").json()
        pages = min(int(d["pages"]), 20)
        for r in d["results"]:
            m24 = r.get("mentions_24h_ago")
            out[str(r["ticker"]).upper()] = [int(r["mentions"]), None if m24 is None else int(m24), int(r["rank"])]
        page += 1
        time.sleep(0.3)
    if len(out) < 50:
        raise RuntimeError(f"only {len(out)} tickers")
    return out


# ── store ──────────────────────────────────────────────────────────────────────────────────────────────────────────────
def _append(kind, rows):
    if not rows:
        return
    try:
        os.makedirs(DIR, exist_ok=True)
        with open(os.path.join(DIR, f"{kind}_{dt.datetime.now(NY):%Y-%m}.jsonl"), "a") as f:
            f.writelines(json.dumps(r, ensure_ascii=False) + "\n" for r in rows)
    except OSError as e:
        log.warning("catalyst: %s history not written: %s", kind, e)


def _save():
    try:
        os.makedirs(DIR, exist_ok=True)
        p = os.path.join(DIR, "latest.json")
        with open(p + ".tmp", "w") as f:
            json.dump({k: v for k, v in S.items() if k != "loaded"}, f, ensure_ascii=False)
        os.replace(p + ".tmp", p)
    except OSError as e:
        log.warning("catalyst: latest.json not written: %s", e)


def _load():
    with _LOCK:
        if S["loaded"]:
            return
        try:
            with open(os.path.join(DIR, "latest.json")) as f:
                S.update(json.load(f))
        except (OSError, ValueError):
            pass
        S["loaded"] = True


def _buzz_before(hours=24, tol=1.0):
    """our own snapshot of `hours` ago (± tol): only a whole list can say that a sector or a ticker fell"""
    if not S["buzz_ts"]:
        return None
    if _C.get("before_for") == S["buzz_ts"]:
        return _C["before"]
    want, best = S["buzz_ts"] - hours * 3600, None
    d = dt.datetime.fromtimestamp(want, NY)
    try:
        with open(os.path.join(DIR, f"buzz_{d:%Y-%m}.jsonl")) as f:
            for line in f:
                r = json.loads(line)
                gap = abs(r["ts"] - want)
                if gap <= tol * 3600 and (best is None or gap < best[0]):
                    best = (gap, r["rows"])
    except (OSError, ValueError, KeyError):
        pass
    _C.update(before_for=S["buzz_ts"], before=best and best[1])
    return _C["before"]


def poll(what=("halts", "news", "buzz")):
    """one round; a source that fails keeps its last good answer and its old time"""
    _load()
    with _POLL:
        for k in what:
            try:
                if k == "halts":
                    rows = parse_halts(_get("https://www.nasdaqtrader.com/rss.aspx?feed=tradehalts").content)
                    lo = _iso(window()[1])
                    rows = [r for r in rows if r["t"] >= lo]                    # the feed also repeats stocks halted for years
                    with _LOCK:
                        old = {(r["s"], r["t"]) for r in S["halts"]}
                        new = [r for r in rows if (r["s"], r["t"]) not in old]
                        S["halts"] = sorted([r for r in S["halts"] if r["t"] >= lo and (r["s"], r["t"]) not in {(x["s"], x["t"]) for x in rows}] + rows, key=lambda r: r["t"])
                        S["halts_ts"] = time.time()
                    _append("halts", new)
                elif k == "news":
                    start = window()[1]
                    rows = read_news(fetch_news(start), _names())
                    with _LOCK:
                        old = {(r["s"], r["x"]) for r in S["news"]}
                        new = [r for r in rows if (r["s"], r["x"]) not in old]
                        S.update(news=rows, news_ts=time.time(), news_from=_iso(start))
                    _append("news", new)
                elif k == "buzz":
                    b = fetch_buzz()
                    with _LOCK:
                        S.update(buzz=b, buzz_ts=time.time())
                    _append("buzz", [{"ts": S["buzz_ts"], "rows": {t: v[0] for t, v in b.items()}}])
            except Exception as e:
                log.warning("catalyst: %s poll failed: %s", k, e)
        with _LOCK:
            _save()
            _C.pop("all", None)


# ── filings ────────────────────────────────────────────────────────────────────────────────────────────────────────────
def filing_words(form, bits) -> str:
    if form.startswith("8-K"):
        w = [x for b, x in ITEMS if bits & b][:2]
        return " · ".join(w) or "შეტყობინება"
    return next((x for p, x in FORMS if re.search(p, form)), "")


def _filings(days=14):
    """{ticker: [{t, form, x}]} of the last days, newest first; re-read when the nightly step has written the file"""
    try:
        m = os.path.getmtime(FILINGS)
    except OSError:
        return {}, None
    today = dt.datetime.now(NY).date()
    if _C.get("fil_key") != (m, today):
        import pandas as pd
        lo = (today - dt.timedelta(days=days) - dt.date(1970, 1, 1)).days
        f = pd.read_parquet(FILINGS, columns=["cik", "form", "fday", "bits", "acc_et"], filters=[("fday", ">=", lo)])
        g = pd.read_parquet(SEGMENTS, columns=["sym", "cik", "hi"])
        g = g[g.hi >= lo]
        out = {}
        for s, form, bits, t in f.merge(g, on="cik").sort_values("acc_et", ascending=False)[["sym", "form", "bits", "acc_et"]].itertuples(index=False):
            w = filing_words(str(form), int(bits))
            if w and pd.notna(t):
                out.setdefault(s, []).append({"t": str(t)[:16], "form": str(form), "x": w})
        _C.update(fil_key=(m, today), fil=out, fil_to=str(f.acc_et.max())[:16] if len(f) else None)
    return _C["fil"], _C["fil_to"]


# ── answers ────────────────────────────────────────────────────────────────────────────────────────────────────────────
def reasons(halts, filings, news, lo) -> dict:
    """{ticker: [{k, t, x, r, u?}]} newest first; r = 1 when it can be the reason of a move"""
    out, runs = {}, {}
    for h in halts:
        if h["t"] >= lo:
            runs.setdefault((h["s"], h["c"]), []).append(h)
    for (s, c), hs in runs.items():
        out.setdefault(s, []).append({"k": "halt", "t": hs[-1]["t"][:16], "r": int(c in HALT_REASON), "x": HALT.get(c, f"შეჩერდა ({c})") + (f" ×{len(hs)}" if len(hs) > 1 else "")})
    for s, fs in filings.items():
        for f in fs:
            if f["t"] >= lo:
                out.setdefault(s, []).append({"k": "sec", "t": f["t"], "r": 1, "x": f"{f['form']}: {f['x']}"})
    for n in news:
        if n["why"] and n["t"] >= lo:
            out.setdefault(n["s"], []).append({"k": "news", "t": n["t"], "r": 1, "x": n["x"], "u": n["u"]})
    for v in out.values():
        v.sort(key=lambda e: e["t"], reverse=True)
    return out


def _sectors():
    p = os.path.join(ROOT, "data", "sector_map.json")
    try:
        m = os.path.getmtime(p)
        if _C.get("sec_m") != m:
            with open(p) as f:
                _C.update(sec=json.load(f), sec_m=m)
    except (OSError, ValueError):
        pass
    return _C.get("sec", {})


def sector_sums(buzz, before, sectors) -> dict:
    """{"total": [now, before], "rows": [[sector, now, before, [top tickers]]]}; before = None until our own list of a day ago exists"""
    def add(src):
        a = {}
        for t, m in src.items():
            if t not in NOT_A_TICKER and sectors.get(t):
                a.setdefault(sectors[t], {})[t] = m
        return a
    now, old = add({t: v[0] for t, v in buzz.items()}), add(before) if before else None
    rows = [[s, sum(a.values()), None if old is None else sum(old.get(s, {}).values()), [[t, a[t]] for t in sorted(a, key=a.get, reverse=True)[:3]]] for s, a in now.items()]
    rows.sort(key=lambda r: -r[1])
    return {"total": [sum(r[1] for r in rows), None if old is None else sum(sum(a.values()) for a in old.values())], "rows": rows}


def everything() -> dict:
    """/api/catalyst/all — {rows: {ticker: {w: [...], b: [mentions, a day ago, rank]}}, sectors, session, from, times}"""
    _load()
    with _LOCK:
        hit = _C.get("all")
        if hit and time.time() - hit[0] < 60:
            return hit[1]
        day, start = window()
        lo = _iso(start)
        fil, fil_to = _filings()
        rows = {t: {"w": w[:4]} for t, w in reasons(S["halts"], fil, S["news"], lo).items()}
        before = _buzz_before()
        for t, v in S["buzz"].items():
            old = v[1] if v[1] is not None else (before or {}).get(t)
            rows.setdefault(t, {})["b"] = [v[0], old, v[2]] + ([1] if t in NOT_A_TICKER else [])
        for t, m in (before or {}).items():
            if t not in S["buzz"]:
                rows.setdefault(t, {})["b"] = [0, m, None]
        res = {"session": day, "from": lo, "rows": rows, "sectors": sector_sums(S["buzz"], before, _sectors()), "sec_to": fil_to,
               "times": {k: S[f"{k}_ts"] and _iso(dt.datetime.fromtimestamp(S[f"{k}_ts"], NY)) for k in ("halts", "news", "buzz")}}
        _C["all"] = (time.time(), res)
        return res


def one(ticker: str) -> dict:
    """/api/catalyst/{ticker} — the same row, plus articles that are not a reason and the filings of the last two weeks"""
    a, t = everything(), ticker.upper().strip()
    sec = _sectors().get(t) or None
    return {"ticker": t, "session": a["session"], "from": a["from"], "times": a["times"], "sec_to": a["sec_to"], **a["rows"].get(t, {}), "sector": sec,
            "sector_buzz": next((r for r in a["sectors"]["rows"] if r[0] == sec), None), "total_buzz": a["sectors"]["total"],
            "articles": [{"t": n["t"], "x": n["x"], "p": n["p"], "u": n["u"]} for n in S["news"] if n["s"] == t and not n["why"]][:5],
            "filings": _filings()[0].get(t, [])[:6]}


def tick(now=None):
    """called every 5 minutes: which sources are due"""
    _load()
    now = now or dt.datetime.now(NY)
    due = []
    if now.weekday() < 5 and 4 <= now.hour < 20:
        due.append("halts")
    if time.time() - (S["news_ts"] or 0) >= (14 * 60 if now.weekday() < 5 and 4 <= now.hour < 20 else 59 * 60):
        due.append("news")
    if time.time() - (S["buzz_ts"] or 0) >= 29 * 60:
        due.append("buzz")
    if due:
        poll(tuple(due))
    return due
