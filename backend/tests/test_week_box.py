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
    assert res[60 + 11]["box7"] == [13.61, 18.16, 7, 1] and res[60 + 10]["box7"][2:] == [7, 0]
