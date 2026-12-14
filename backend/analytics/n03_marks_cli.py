"""CLI for N0.3: `python -m analytics.n03_marks_cli` = full build (hist 2004-21 + prod 2021→); `--nightly` = current prod year only —
and, in the first week of January, the year that just ended too (2026-12-14 review: the 12-31 session is processed on the morning of
01-01, when "the current year" is already the new one, so the old year's last sessions never reached the lake; the TZ rows, which
arrive one night late, would lose two)."""
import sys
import pandas as pd
from .n03_marks import build

if __name__ == "__main__":
    if "--nightly" in sys.argv:
        t = pd.Timestamp.today()
        build(years=([t.year - 1] if (t.month == 1 and t.day <= 7) else []) + [t.year], eras=("prod",))
    else:
        build()
