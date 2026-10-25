"""Bulk, resumable download of Massive fundamentals / filings while the Advanced plan is active (2026-10-25, user "ki"
to: financial statements 2009+, 8-K events, Form 4 insider, float). Raw store for research — nothing reads it yet.

Every dataset is paged through next_url (cursor) and written as page_00000.jsonl.gz … under
/Volumes/QUANT_RESEARCH/source_data/massive/<dataset>/; state.json keeps the next cursor, so a re-run resumes.
Point-in-time: statements carry filing_date — any study must join on filing_date, never period_end.
ratios / float have no history in the API (current snapshot only) → saved once as a dated snapshot.
13-F holdings are NOT fetched (hundreds of millions of rows) — decide separately.
usage: .venv/bin/python massive_bulk_fetch.py [dataset ...]   (default: all)
"""
from __future__ import annotations

import gzip, json, os, sys, time
from concurrent.futures import ThreadPoolExecutor
from datetime import date

import requests
from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))
KEY = os.environ["MASSIVE_API_KEY"]
ROOT = "/Volumes/QUANT_RESEARCH/source_data/massive"
API = "https://api.massive.com"
DATASETS = {
    "income_statements":  "/stocks/financials/v1/income-statements?limit=50000",
    "balance_sheets":     "/stocks/financials/v1/balance-sheets?limit=50000",
    "cash_flow":          "/stocks/financials/v1/cash-flow-statements?limit=50000",
    "form4":              "/stocks/filings/vX/form-4?limit=50000&sort=filing_date.asc",
    "8k_disclosures":     "/stocks/filings/8-K/vX/disclosures?limit=50000&sort=filing_date.asc",
    f"float_snapshot_{date.today()}":  "/stocks/vX/float?limit=50000",
    f"ratios_snapshot_{date.today()}": "/stocks/financials/v1/ratios?limit=50000",
}


def _get(url):
    for k in range(8):
        try:
            r = requests.get(url + ("&" if "?" in url else "?") + f"apiKey={KEY}", timeout=120)
            if r.status_code == 429:
                time.sleep(2 + 3 * k); continue
            r.raise_for_status(); return r.json()
        except Exception as e:
            err = e; time.sleep(2 + 3 * k)
    raise RuntimeError(f"giving up on {url[:120]}: {err}")


def run(name):
    d = f"{ROOT}/{name}"; os.makedirs(d, exist_ok=True); sp = f"{d}/state.json"
    st = json.load(open(sp)) if os.path.exists(sp) else {"next": API + DATASETS[name], "page": 0, "rows": 0, "done": False}
    t0 = time.time()
    while not st["done"]:
        js = _get(st["next"]); res = js.get("results") or []
        if res:
            p = f"{d}/page_{st['page']:05d}.jsonl.gz"
            with gzip.open(p + ".tmp", "wt") as f:
                for r in res: f.write(json.dumps(r) + "\n")
            os.replace(p + ".tmp", p)
        st["page"] += 1; st["rows"] += len(res)
        nxt = js.get("next_url")
        st["next"], st["done"] = (nxt, False) if (nxt and res) else (None, True)
        json.dump(st, open(sp, "w"))
        if st["page"] % 20 == 0 or st["done"]:
            print(f"[{time.time()-t0:6.0f}s] {name}: pages {st['page']} rows {st['rows']:,}{' DONE' if st['done'] else ''}", flush=True)
    return name, st["rows"]


if __name__ == "__main__":
    names = sys.argv[1:] or list(DATASETS)
    with ThreadPoolExecutor(len(names)) as ex:
        for name, rows in ex.map(run, names):
            print("finished", name, rows, flush=True)
