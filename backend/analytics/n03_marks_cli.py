"""CLI for N0.3: `python -m analytics.n03_marks_cli` = full build (hist 2004-21 + prod 2021→); `--nightly` = current prod year only."""
import sys
import pandas as pd
from .n03_marks import build

if __name__ == "__main__":
    if "--nightly" in sys.argv:
        build(years=[pd.Timestamp.today().year], eras=("prod",))
    else:
        build()
