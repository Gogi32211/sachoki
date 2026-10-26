"""Nightly fetch of the SEC Insider Transactions quarterly data sets for the INSIDER_BUY forward read
(2026-10-26, user "gaakete 2": no more manual downloads for insider_forward.py).

The sealed forward test (insider_forward.py, FILINGS 2026-04-01 … 2027-02-28, read ≥ 2027-06-01) is defined on these
archives. The Massive Form 4 store agrees on only ~90 % of the events (research_out/insider_source_parity_v1: same
filing dates, but tickers / owner relationship / values differ on ~10 %), so the sealed read keeps the SEC source and
this script simply downloads each needed quarter once it is published (SEC posts a quarter some weeks after it ends).
Polite: one HEAD per missing quarter per night, SEC User-Agent with contact, existing files skipped.
"""
from __future__ import annotations

import os, sys, time
import requests

RAW = "/Users/sachoki/MASSIVE_DATA/INSIDER_FORM345/raw"
UA = {"User-Agent": "sachoki-desktop research demetrashviligoga@gmail.com"}
URL = "https://www.sec.gov/files/structureddata/data/insider-transactions-data-sets/{q}_form345.zip"
QUARTERS = ["2026q2", "2026q3", "2026q4", "2027q1"]          # the forward window 2026-04-01 … 2027-02-28


def main() -> int:
    if not os.path.isdir(RAW):
        print("RAW folder missing:", RAW); return 1
    for q in QUARTERS:
        dst = os.path.join(RAW, f"{q}_form345.zip")
        if os.path.exists(dst):
            continue
        h = requests.head(URL.format(q=q), headers=UA, timeout=60)
        if h.status_code != 200:
            print(q, "not published yet", h.status_code); continue
        r = requests.get(URL.format(q=q), headers=UA, timeout=600); r.raise_for_status()
        with open(dst + ".tmp", "wb") as f:
            f.write(r.content)
        os.replace(dst + ".tmp", dst)
        print(q, "downloaded", len(r.content), "bytes"); time.sleep(1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
