"""BOX7 / BOX↑ / BOX↓ must be known at the close of their week, stay narrow, never overlap, and wait for the week to end."""
import numpy as np
import pandas as pd

import setup_marks as sm
import week_box as W

# weekly bars of the user's picture: RGTI, weeks of 16 Jun - 15 Sep 2025 (high, low, close)
RGTI = [(12.03, 10.30, 11.07), (13.47, 11.14, 13.45), (14.24, 12.08, 12.18), (17.39, 12.16, 17.16), (17.39, 14.75, 15.44), (16.32, 13.61, 14.12), (16.86, 14.30, 15.44),
        (18.16, 15.21, 16.65), (17.04, 13.82, 14.82), (17.27, 14.12, 16.23), (16.03, 14.47, 15.10), (20.12, 14.98, 19.09), (29.09, 18.66, 28.52)]


def _picture():
    r = np.random.default_rng(3)
    c = 9 + np.cumsum(r.normal(0, 1.2, 60)) * .4                                # a restless past with weekly ranges of about 2.7
    c = c - c[-1] + 11
    back = [(x + 1.4, x - 1.3, x) for x in c + max(0, 3 - c.min())]
    return (np.array(x) for x in zip(*(back + RGTI)))


def _walk(seed, n=500):
    r = np.random.default_rng(seed)
    c = 50 * np.exp(np.cumsum(r.normal(0, .035, n)))
    o = np.r_[c[0], c[:-1]]
    return np.maximum(o, c) * (1 + r.uniform(0, .03, n)), np.minimum(o, c) * (1 - r.uniform(0, .03, n)), c


def test_the_picture_itself():
    h, l, c = _picture()
    z = [x for x in W.zones(h, l, c) if x["s"] == 60 + 4]
    assert len(z) == 1 and z[0]["i"] == 60 + 10 and z[0]["j"] == 60 + 11 and z[0]["d"] == 1
    assert z[0]["edges"][-1] == (13.61, 18.16)


def test_causal_narrow_and_apart():
    seen = {1: 0, -1: 0}
    for k in range(40):
        h, l, c = _walk(k)
        a = sm._atr(h, l, c)
        full = W.zones(h, l, c)
        for p, q in zip(full, full[1:]):
            assert q["s"] >= p["j"]
        for z in full:
            s, i, j = z["s"], z["i"], z["j"]
            assert i == s + 6 and np.ptp(c[s:i + 1]) <= .95 * a[s - 1] + 1e-9
            assert all(H - L <= 1.7 * a[s - 1] + 1e-9 for L, H in z["edges"])
            cut = W.zones(h[:i + 1], l[:i + 1], c[:i + 1])[-1]                  # known with the bars up to that close only
            assert (cut["s"], cut["i"], cut["j"], cut["edges"]) == (s, i, None, z["edges"][:1])
            for t in range(i + 1, j or len(c)):
                L, H = z["edges"][t - i - 1]
                assert L <= c[t] <= H
            if j is not None:
                L, H = z["edges"][-1]
                assert c[j] > H if z["d"] > 0 else c[j] < L
                assert W.zones(h[:j + 1], l[:j + 1], c[:j + 1])[-1]["d"] == z["d"]
                seen[z["d"]] += 1
    assert min(seen.values()) >= 20


def test_week_ends():
    assert W.last_session("2026-12-20") == W.last_session("2026-12-21") == "2026-12-24"      # Christmas Friday; Sunday and Monday stamps
    assert W.last_session("2026-12-13") == W.last_session("2026-12-18") == "2026-12-18"
    t = lambda x: pd.Timestamp(x, tz="UTC")
    assert not W.finished("2026-12-13", t("2026-12-18 20:30")) and W.finished("2026-12-13", t("2026-12-18 21:01"))


def test_weekly_refresh_runs_after_the_last_session():
    t = lambda x: pd.Timestamp(x, tz="UTC")                                   # the nightly starts at 23:00 UTC, two hours after the close
    want = {"2026-12-18 23:00": True, "2026-12-23 23:00": False, "2026-12-24 23:00": True, "2026-12-28 23:00": False, "2026-12-31 23:00": True,
            "2027-01-04 23:00": False, "2027-01-07 23:00": False, "2027-01-08 23:00": True, "2027-01-08 20:00": False}
    assert {k: W.week_over(t(k)) for k in want} == want


def test_a_running_week_gives_no_mark(monkeypatch):
    h, l, c = _picture()
    d = pd.date_range(end="2025-09-14", periods=len(c), freq="7D")
    for over, want in ((False, [["BOX7"], None, None]), (True, [["BOX7"], ["BOX↑"], None])):
        n = len(c) - 1                                                        # the newest bar is the week of the break
        df = pd.DataFrame(dict(high=h[:n], low=l[:n], close=c[:n]), index=d[:n])
        monkeypatch.setattr(W, "finished", lambda *_: over)
        res = [dict(date=str(x)[:10]) for x in d]
        W.attach_bars(res, df)
        assert [res[60 + k].get("setup_marks") for k in (10, 11, 12)] == want
    assert res[60 + 11]["box7"] [:4] == [13.61, 18.16, 7, 1] and res[60 + 10]["box7"][2:4] == [7, 0]


def test_daily_chart_carries_the_same_zone_on_the_last_session(monkeypatch):
    h, l, c = _picture()
    d = pd.date_range(end="2025-09-14", periods=len(c), freq="7D")
    df = pd.DataFrame(dict(high=h, low=l, close=c), index=d)
    monkeypatch.setattr(W, "finished", lambda *_: True)
    wk = [dict(date=str(x)[:10]) for x in d]
    W.attach_bars(wk, df)
    days = [dict(date=str(x)[:10]) for x in pd.bdate_range("2025-05-01", "2025-09-19")]
    W.attach_daily(days, df)
    got = {b["date"]: b["box7"] for b in days if "box7" in b}
    want = {W.last_session(b["date"]): b["box7"] for b in wk if "box7" in b and W.last_session(b["date"]) >= "2025-05-01"}
    assert got.keys() == want.keys() and len(got) >= 2 and not any("setup_marks" in b for b in days)
    for k, v in got.items():
        assert v[:4] == want[k][:4] and pd.Timestamp(v[4]).dayofweek == 0 and pd.Timestamp(v[4]) - pd.Timestamp(want[k][4]) == pd.Timedelta(days=1)


def test_ultra_rows(monkeypatch, tmp_path):
    import json
    f = tmp_path / "x.json"
    f.write_text(json.dumps({"date": "2026-12-22", "done": False, "rows": {"A": [10, 12, 9, 0, 0, 11], "B": [10, 12, 8, 1, 2, 13]},
                            "days": {"B": [11, 13, 7, -1, 0, 10.5], "D": [5, 6, 9, 0, 0, 5.5]},
                            "out": {"B": [[-1, 0], [1, 3]]}}))
    monkeypatch.setattr(W, "FILE_LATEST", str(f)); W.LATEST.clear()
    row = lambda t, day="2026-12-22", p=None: W.attach_latest([dict(ticker=t, scan_date=day, last_price=p)])[0]
    assert [row("A", p=p).get("box7") for p in (11, 12.5, 9.5, None)] == ["IN", "IN▲", "IN▼", "IN"]
    x = row("B", "2026-12-23")
    assert (x["box7"], x["box7_low"], x["box7_high"], x["box7_weeks"]) == ("BOX↑ 2", 10, 12, 8)
    assert (x["dbox7"], x["dbox7_low"], x["dbox7_high"], x["dbox7_days"]) == ("DBOX↓ 0", 11, 13, 7)
    assert x["box7_out"] == ["B↓ 0", "B↑ 3"] and "box7_out" not in row("A") and "box7_out" not in row("B", "2026-12-24")
    assert row("D")["dbox7"] == "IN" and row("D", "2026-12-23", 6.2)["dbox7"] == "IN▲" and "box7" not in row("D") and "dbox7" not in row("A")
    assert "box7" not in row("A", "2026-12-21") and "box7" not in row("A", "2026-12-24") and "box7" not in row("C")
    W.LATEST.clear()


def test_day_box_is_the_same_rule_on_daily_bars(monkeypatch):
    h, l, c = _picture()
    d = pd.bdate_range(end="2025-09-12", periods=len(c))
    df = pd.DataFrame(dict(high=h, low=l, close=c), index=d)
    res = [dict(date=str(x)[:10]) for x in d]
    W.attach_day_box(res, df)
    wk = [dict(date=str(x)[:10]) for x in d]
    monkeypatch.setattr(W, "finished", lambda *_: True)
    W.attach_bars(wk, df)
    got = [b.get("dbox7") for b in res]
    assert got == [b.get("box7") for b in wk] and sum(x is not None for x in got) >= 8 and not any("setup_marks" in b or "box7" in b for b in res)
    monkeypatch.setattr(W, "day_over", lambda *_: False)                       # a running day carries no mark
    res2 = [dict(date=str(x)[:10]) for x in d]
    W.attach_day_box(res2, df)
    assert "dbox7" not in res2[-1] and [b.get("dbox7") for b in res2[:-1]] == got[:-1]


def test_a_day_is_over_at_the_close():
    t = lambda s: pd.Timestamp(s, tz="America/New_York").tz_convert("UTC")
    assert not W.day_over("2026-12-22", t("2026-12-22 15:59")) and W.day_over("2026-12-22", t("2026-12-22 16:00"))
    assert W.day_over("2026-12-24", t("2026-12-24 13:00"))                     # half day


def test_daily_exit_uses_the_frame_of_the_last_finished_week(monkeypatch):
    h, l, c = _picture()
    w = pd.date_range(end="2025-09-14", periods=len(c), freq="7D")
    k = 60 + 10                                                               # the BOX7 week, frame 13.61-18.16; the next one closes above it
    days = pd.bdate_range("2025-05-01", str(pd.Timestamp(W.last_session(w[k + 1])))[:10])
    first = next(i for i, x in enumerate(days) if str(x)[:10] > W.last_session(w[k]))
    x = np.full(len(days), 15.0)
    x[first - 3] = 30                                                         # before the zone is known: no mark
    x[first:first + 5] = [18.16, 18.5, 19, 18, 13.5]                          # on the edge, out, still out, back in, out below
    df = pd.DataFrame(dict(close=x), index=days)
    key = lambda i: str(days[i])[:10]
    for weeks, over, want in ((k + 2, True, {1: 1, 4: -1}), (k + 1, True, {1: 1, 4: -1}), (k + 2, False, {1: 1, 4: -1}), (k, True, {})):
        monkeypatch.setattr(W, "finished", lambda *_: over)                   # broken zone / open zone / running week in the data / zone not known yet
        monkeypatch.setattr(W, "day_over", lambda *_: True)
        res = [dict(date=str(q)[:10]) for q in days]
        W.attach_exits(res, df, pd.DataFrame(dict(high=h[:weeks], low=l[:weeks], close=c[:weeks]), index=w[:weeks]))
        got = {b["date"]: b["box7_out"] for b in res if "box7_out" in b and b["date"] >= key(first)}
        assert got == {key(first + i): [s, 13.61, 18.16] for i, s in want.items()}
    monkeypatch.setattr(W, "finished", lambda *_: True); monkeypatch.setattr(W, "day_over", lambda *_: False)
    res = [dict(date=str(q)[:10]) for q in days]
    W.attach_exits(res, df, pd.DataFrame(dict(high=h[:k + 1], low=l[:k + 1], close=c[:k + 1]), index=w[:k + 1]))
    assert "box7_out" not in res[first + 4] and "box7_out" in res[first + 1]   # the running day gives no mark


def test_the_nightly_file_has_the_exits_of_the_chart():
    h, l, c = _picture()
    w = pd.date_range(end="2025-09-14", periods=len(c), freq="7D")
    k = 60 + 10
    days = pd.bdate_range("2025-05-01", W.last_session(w[k + 1]))
    first = next(i for i, x in enumerate(days) if str(x)[:10] > W.last_session(w[k]))
    x = np.full(len(days), 15.0)
    x[first:first + 5] = [18.16, 18.5, 19, 18, 13.5]
    wk = pd.DataFrame(dict(ticker="A", w=[(q + pd.Timedelta(days=1)).date() for q in w[:k + 1]], h=h[:k + 1], l=l[:k + 1], c=c[:k + 1]))
    dy = pd.DataFrame(dict(ticker="A", date=days, c=x))
    n = len(days) - 1
    want = {"A": [[-1, n - first - 4], [1, n - first - 1]]}
    import json
    assert json.loads(json.dumps(W._newest_exits(wk, dy, True))) == want      # it is saved as json
    more = pd.concat([wk, wk.iloc[-1:].assign(w=(w[k + 1] + pd.Timedelta(days=1)).date(), c=99.0)])
    assert W._newest_exits(more, dy, False) == want                           # the running week is left out
