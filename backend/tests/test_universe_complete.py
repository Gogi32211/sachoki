"""2026-12-26: the all-US list was cut at 5,000 names in alphabetical order, so NYSE stocks from W on were never in the app."""
import logging

import data_polygon
import scanner


def _pages(monkeypatch, names):
    def page(url, params, timeout=15):
        i = int(url.split("#")[1]) if "#" in url else 0
        nxt = i + 1000
        return {"results": [{"ticker": t} for t in names[i:nxt]], "next_url": f"http://x#{nxt}" if nxt < len(names) else None}
    monkeypatch.setattr(data_polygon, "_fetch_ticker_page", page)
    monkeypatch.setattr(data_polygon, "_key", lambda: "k")
    monkeypatch.setattr(data_polygon.time, "sleep", lambda s: None)
    monkeypatch.setattr(data_polygon, "polygon_available", lambda: True)


def test_no_name_is_cut_from_the_end_of_the_alphabet(monkeypatch, tmp_path):
    names = sorted({a + b + c + d for a in "ABW" for b in "ABCDEFGHIJKLM" for c in "ABCDEFGHIJKLM" for d in "ABCDEFGHIJKLMN"})[:7000] + ["XPO", "YETI"]
    _pages(monkeypatch, names)
    monkeypatch.setattr("tempfile.gettempdir", lambda: str(tmp_path))
    for u in ("russell2k", "nasdaq"):
        got = scanner.get_universe_tickers(u)
        assert len(names) > 5000 and set(names) <= set(got)
    got = set(scanner.get_universe_tickers("russell2k"))
    assert {"ASML", "HEI.A", "NVO"} <= got and not {"BRK.B", "BF.B"} & got          # those two are in the sp500 list as BRK-B / BF-B


def test_a_cut_list_is_reported(monkeypatch, caplog):
    _pages(monkeypatch, [f"A{a}{b}{c}" for a in "ABCDEFGHIJ" for b in "ABCDEFGHIJ" for c in "ABCDEFGHIJ"] + ["ZTS"])
    with caplog.at_level(logging.ERROR):
        assert len(data_polygon.get_all_us_tickers(limit=500)) == 500
    assert "CUT" in caplog.text
