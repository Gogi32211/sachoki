"""2026-12-13: the record-based self-heal missed forward splits (MNST 2:1, SNEX/RUSHA/RUSHB 3:2, CLBK 11:5 — the record held
reverse splits only), a vendor date two bars late (APUS 1:10 recorded 07-24, step on 07-22) and a record date with no stored bar
(GIBO 1:25 on 06-29, first bar 06-30). reference_seams now reads every split and looks for the step within ±3 stored bars."""
from datetime import date, timedelta

import duckdb
import pandas as pd

from studio.split_rebase import reference_seams


def _days(n, end_back=3):
    out, d = [], date.today() - timedelta(days=end_back)
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d -= timedelta(days=1)
    return sorted(out)


def _conn(series):
    c = duckdb.connect()
    c.execute("CREATE TABLE bars (ticker VARCHAR, date DATE, universe VARCHAR, open DOUBLE, close DOUBLE)")
    c.execute("CREATE TABLE split_rebase_log (ticker VARCHAR, seam_date DATE, factor DOUBLE, rows_rebased BIGINT, "
              "labels_cleared BIGINT, source VARCHAR, applied_at TIMESTAMP)")
    for tk, rows in series.items():
        for d, o, cl in rows:
            c.execute("INSERT INTO bars VALUES (?, ?, 'nasdaq', ?, ?)", [tk, d, o, cl])
    return c


def _record(tmp_path, rows):
    p = tmp_path / "splits_record.parquet"
    pd.DataFrame(rows, columns=["ticker", "d", "k"]).to_parquet(p, index=False)
    return str(p)


def _path(days, before, after, i):
    """closes `before` up to bar i-1, `after` from bar i on; open = close."""
    return [(d, (before if j < i else after), (before if j < i else after)) for j, d in enumerate(days)]


def test_forward_split_is_found(tmp_path):            # MNST 2:1 — stored 91 → 45.5, record k = 0.5
    days = _days(30); i = 20
    c = _conn({"MNST": _path(days, 91.0, 45.5, i)})
    ref = _record(tmp_path, [("MNST", days[i].isoformat(), 0.5)])
    out = reference_seams(c, ["MNST"], lookback_days=120, ref_path=ref)
    assert [(t, d, round(f, 6)) for t, d, f, _ in out] == [("MNST", days[i].isoformat(), 2.0)]


def test_three_for_two_forward(tmp_path):              # SNEX 3:2 — k = 2/3, factor 1.5
    days = _days(30); i = 15
    c = _conn({"SNEX": _path(days, 110.9, 70.7, i)})
    ref = _record(tmp_path, [("SNEX", days[i].isoformat(), 2 / 3)])
    out = reference_seams(c, ["SNEX"], lookback_days=120, ref_path=ref)
    assert len(out) == 1 and round(out[0][2], 6) == 1.5


def test_record_date_two_bars_late(tmp_path):          # APUS 1:10 — record says bar i+2, the step is on bar i
    days = _days(30); i = 18
    c = _conn({"APUS": _path(days, 0.65, 6.6, i)})
    ref = _record(tmp_path, [("APUS", days[i + 2].isoformat(), 10.0)])
    out = reference_seams(c, ["APUS"], lookback_days=120, ref_path=ref)
    assert [(t, d) for t, d, _, _ in out] == [("APUS", days[i].isoformat())] and round(out[0][2], 6) == 0.1


def test_no_bar_on_record_date(tmp_path):              # GIBO 1:25 — the record date is missing from the store
    days = _days(30); i = 12
    rows = [r for j, r in enumerate(_path(days, 1.25, 22.7, i)) if j != i]      # bar i absent; first new-basis bar = i+1
    c = _conn({"GIBO": rows})
    ref = _record(tmp_path, [("GIBO", days[i].isoformat(), 25.0)])
    out = reference_seams(c, ["GIBO"], lookback_days=120, ref_path=ref)
    assert [(t, d) for t, d, _, _ in out] == [("GIBO", days[i + 1].isoformat())] and round(out[0][2], 6) == 0.04


def test_adjusted_split_and_real_crash_are_left_alone(tmp_path):
    days = _days(30); i = 20
    c = _conn({"OKAY": _path(days, 50.0, 50.4, i),          # already adjusted: no step at all
               "CRSH": _path(days, 30.0, 12.0, i)})         # 3:2 on record but a −60 % move: neither 1 nor 2/3 → never guess
    ref = _record(tmp_path, [("OKAY", days[i].isoformat(), 0.5), ("CRSH", days[i].isoformat(), 2 / 3)])
    assert reference_seams(c, ["OKAY", "CRSH"], lookback_days=120, ref_path=ref) == []


def test_already_logged_seam_is_skipped(tmp_path):
    days = _days(30); i = 20
    c = _conn({"MNST": _path(days, 91.0, 45.5, i)})
    c.execute("INSERT INTO split_rebase_log VALUES ('MNST', ?, 2.0, 1, 0, 'test', now())", [days[i]])
    ref = _record(tmp_path, [("MNST", days[i].isoformat(), 0.5)])
    assert reference_seams(c, ["MNST"], lookback_days=120, ref_path=ref) == []


def test_old_reverse_only_file_still_works(tmp_path):  # fallback: splits_reverse.parquet schema (ticker, d, ratio)
    days = _days(30); i = 20
    c = _conn({"RVS": _path(days, 0.2, 2.0, i)})
    p = tmp_path / "splits_reverse.parquet"
    pd.DataFrame([("RVS", days[i].isoformat(), 10.0)], columns=["ticker", "d", "ratio"]).to_parquet(p, index=False)
    out = reference_seams(c, ["RVS"], lookback_days=120, ref_path=str(p))
    assert len(out) == 1 and round(out[0][2], 6) == 0.1


def test_fetch_referee():                              # confirm_with_fetch: store-only step vs a step the vendor also has
    from studio.split_rebase import confirm_with_fetch, strict_record_match
    dd = ["2026-07-15", "2026-07-16", "2026-07-17", "2026-07-20", "2026-07-21", "2026-07-22", "2026-07-23"]
    stored = dict(zip(dd, [91, 90, 92, 45.5, 46, 45, 46]))
    vendor_one_basis = [{"date": d, "close": c} for d, c in zip(dd, [45.5, 45, 46, 45.5, 46, 45, 46])]
    vendor_same_step = [{"date": d, "close": c} for d, c in stored.items()]
    assert confirm_with_fetch(stored, vendor_one_basis, "2026-07-20", 2.0) is True
    assert confirm_with_fetch(stored, vendor_same_step, "2026-07-20", 2.0) is False     # PRFX/IBG kind: never rebase
    assert confirm_with_fetch(stored, vendor_one_basis[:3], "2026-07-20", 2.0) is None    # no overlap after the seam
    assert strict_record_match(0.507, 2.0) and not strict_record_match(2.13, 0.25)      # PRFX 1:4 with a ×2.13 step
