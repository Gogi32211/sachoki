"""catalyst.py: what counts as a reason, what is left out, and how a fall in mentions is measured. No network."""
import datetime as dt
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import catalyst as c  # noqa: E402

NAMES = {"DFLI": "Dragonfly Energy Holdings Corp.", "AAPL": "Apple Inc.", "MU": "Micron Technology, Inc.", "CAT": "Caterpillar Inc.", "PODD": "Insulet Corporation", "CORZ": "Core Scientific"}


def _n(title, tickers, pub="GlobeNewswire Inc.", text="", at="2026-12-30T13:00:00Z"):
    return {"title": title, "description": text, "publisher": {"name": pub}, "published_utc": at, "tickers": tickers, "article_url": "https://x"}


def test_news_reason_or_not():
    got = c.read_news([
        _n("Dragonfly Energy wins court ruling", ["DFLI", "AAPL"]),                                              # the peer tag is dropped
        _n("Airwheel Smart Electric Suitcase Wins Award", ["AAPL"]),                                             # not about Apple
        _n("CAT Class Action Notice: Robbins LLP Reminds Investors of the Deadline", ["CAT"]),                   # law-firm advert
        _n("Company X expands (NASDAQ: DFLI)", ["DFLI"]),
        _n("Why Micron Stock Keeps Falling", ["MU"], "The Motley Fool"),
        _n("Why Insulet (PODD) is a Top Momentum Stock for the Long-Term", ["PODD"], "Zacks Investment Research"),
        _n("Why Crypto Stock Core Scientific Could Be a Big Winner in 2027", ["CORZ"], "The Motley Fool")], NAMES)
    assert [(r["s"], r["why"]) for r in got] == [("DFLI", True), ("DFLI", True), ("MU", True), ("PODD", False), ("CORZ", False)]
    assert got[0]["t"] == "2026-12-30 08:00"                                                                    # New York time


def test_halts_and_filings():
    xml = b"""<rss xmlns:ndaq="http://www.nasdaqtrader.com/"><channel>%s</channel></rss>""" % b"".join(
        b"<item><ndaq:HaltDate>12/30/2026</ndaq:HaltDate><ndaq:HaltTime>%s</ndaq:HaltTime><ndaq:IssueSymbol>%s</ndaq:IssueSymbol><ndaq:ReasonCode>%s</ndaq:ReasonCode></item>" % x
        for x in ((b"09:36:22.556", b"DFLI", b"LUDP"), (b"09:45:00", b"DFLI", b"LUDP"), (b"10:00:00", b"AAA", b"T1"), (b"bad", b"BBB", b"T1")))
    h = c.parse_halts(xml)
    assert len(h) == 3
    fil = {"DFLI": [{"t": "2026-12-29 17:00", "form": "8-K", "x": "x"}, {"t": "2026-12-29 15:00", "form": "8-K", "x": "before the previous close"}]}
    r = c.reasons(h, fil, [], "2026-12-29 16:00")
    assert [(e["k"], e["t"], e["r"]) for e in r["DFLI"]] == [("halt", "2026-12-30 09:45", 0), ("sec", "2026-12-29 17:00", 1)] and "×2" in r["DFLI"][0]["x"]
    assert r["AAA"][0]["r"] == 1
    assert c.filing_words("8-K", 1 | 4) == "ფინანსური შედეგები · მნიშვნელოვანი ხელშეკრულება" and c.filing_words("424B5", 0) and not c.filing_words("DEF 14A", 0)


def test_window_over_weekend_holiday_and_half_day():
    at = lambda *a: dt.datetime(*a, tzinfo=c.NY)
    iso = lambda n: (c.window(n)[0], c._iso(c.window(n)[1]))
    assert iso(at(2026, 12, 30, 8)) == ("2026-12-30", "2026-12-29 16:00")
    assert iso(at(2026, 12, 27, 12)) == ("2026-12-24", "2026-12-23 16:00")
    assert iso(at(2026, 12, 28, 5)) == ("2026-12-28", "2026-12-24 13:00")


def test_buzz_fall_needs_a_whole_list_of_a_day_ago(tmp_path, monkeypatch):
    monkeypatch.setattr(c, "DIR", str(tmp_path)); monkeypatch.setattr(c, "_C", {})
    now = dt.datetime(2026, 12, 30, 12, tzinfo=c.NY).timestamp()
    monkeypatch.setitem(c.S, "buzz_ts", now)
    assert c._buzz_before() is None
    with open(tmp_path / "buzz_2026-12.jsonl", "w") as f:
        for h, m in ((24.4, 8), (23.9, 9), (20, 1)):
            f.write(json.dumps({"ts": now - h * 3600, "rows": {"MU": m}}) + "\n")
    c._C.clear()
    assert c._buzz_before() == {"MU": 9}
    sec = {"MU": "Technology", "DTE": "Utilities", "CAT": "Industrials"}
    s = c.sector_sums({"MU": [20, 9, 1], "DTE": [50, 1, 2]}, {"MU": 9, "CAT": 4}, sec)
    assert s["rows"] == [["Technology", 20, 9, [["MU", 20]]]] and s["total"] == [20, 13]
    assert c.sector_sums({"MU": [20, 9, 1]}, None, sec)["total"] == [20, None]


def test_failed_source_keeps_the_last_answer(tmp_path, monkeypatch):
    monkeypatch.setattr(c, "DIR", str(tmp_path))
    monkeypatch.setitem(c.S, "loaded", True); monkeypatch.setitem(c.S, "buzz", {"MU": [5, 4, 1]}); monkeypatch.setitem(c.S, "buzz_ts", 1.0)
    def boom(): raise RuntimeError("page 3 missing")
    monkeypatch.setattr(c, "fetch_buzz", boom)
    c.poll(("buzz",))
    assert c.S["buzz"] == {"MU": [5, 4, 1]} and c.S["buzz_ts"] == 1.0
