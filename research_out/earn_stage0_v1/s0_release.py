"""EARN stage 0 · step 3 — the earnings RELEASE clock from the filing text (no prices, no outcomes).
Only filings already selected from metadata (8-K Item 2.02 / pre-2004-08-23 Item 12 / earnings-described 6-K, primary of each
duplicate group) are fetched: primary document first, Exhibit 99.x only when the primary yields no release date.
SEC fair access: ≤ 7 requests / s in total, retry with back-off, a declared User-Agent. Resumable (data/release_raw.parquet).
Source priority for the release date: (1) 'On DATE ... issued / released / announced ...' in the Item 2.02 / 12 text,
(2) 'press release dated DATE', (3) the Exhibit 99 dateline; acceptance time is used only as described in classify().
Time cues: explicit 'after the (market) close' / 'before the (market) open(s)'; conference-call time stated for 'today'."""
import os, re, sys, time, threading, html, concurrent.futures as cf
import numpy as np, pandas as pd, requests
H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/data"; RAW = f"{OUT}/release_raw.parquet"
UA = {"User-Agent": "sachoki-desktop research demetrashviligoga@gmail.com", "Accept-Encoding": "gzip, deflate"}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
RATE = 8.0; _lock = threading.Lock(); _next = [time.time()]


def throttle():
    with _lock:
        now = time.time(); wait = _next[0] - now; _next[0] = max(now, _next[0]) + 1.0 / RATE
    if wait > 0: time.sleep(wait)


S = requests.Session(); S.headers.update(UA)


def get(url):
    for k in range(5):
        throttle()
        try:
            r = S.get(url, timeout=30)
            if r.status_code == 200: return r.text
            if r.status_code == 404: return None
            if r.status_code in (403, 429, 503): time.sleep(10 * (k + 1)); continue
        except Exception:
            time.sleep(3 * (k + 1))
    return None


MON = r"(Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|June?|July?|Aug(?:ust)?|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)\.?"
DATE = rf"{MON}\s+(\d{{1,2}})\s*,?\s*(\d{{4}})"
P1 = re.compile(rf"\bOn\s+{DATE}\s*,?.{{0,250}}?\b(issu|releas|announc|report|publish|disseminat|distribut)", re.I)
P1b = re.compile(rf"\b(?:issued|released|announced|dated|disseminated|reported)\s+(?:on\s+)?{DATE}", re.I)
P2 = re.compile(rf"press\s+release\s+(?:dated|issued(?:\s+on)?|of)\s+{DATE}", re.I)
P3 = re.compile(DATE, re.I)
AMC = re.compile(r"after\s+(?:the\s+)?(?:market|markets|stock\s+market|nasdaq|nyse)?\s*clos|after\s+(?:the\s+)?close\s+of\s+(?:the\s+)?(?:market|trading)|after\s+market\s+hours|after\s+the\s+bell", re.I)
BMO = re.compile(r"before\s+(?:the\s+)?(?:market|markets|stock\s+market|nasdaq|nyse)?\s*open|prior\s+to\s+(?:the\s+)?(?:market|markets)?\s*open|before\s+market\s+hours|pre-?market", re.I)
CALL = re.compile(r"conference\s+call[^.]{0,200}?today[^.]{0,120}?(\d{1,2})(?::(\d{2}))?\s*(a\.?\s?m\.?|p\.?\s?m\.?)|today[^.]{0,80}?conference\s+call[^.]{0,120}?(\d{1,2})(?::(\d{2}))?\s*(a\.?\s?m\.?|p\.?\s?m\.?)", re.I)
MI = {m: i + 1 for i, m in enumerate(["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"])}


def to_text(s):
    s = re.sub(r"(?is)<(script|style).*?</\1>", " ", s); s = re.sub(r"(?s)<[^>]+>", " ", s); s = html.unescape(s)
    return re.sub(r"\s+", " ", s)


def dt(m, off=0):
    try: return f"{int(m.group(3 + off)):04d}-{MI[m.group(1 + off)[:3].lower()]:02d}-{int(m.group(2 + off)):02d}"
    except Exception: return None


def item_text(t):
    m = re.search(r"Item\s*(?:2\.02|12)\b[^A-Za-z]{0,10}", t, re.I)
    if not m: return t[:4000]
    seg = t[m.start(): m.start() + 4000]; e = re.search(r"\sItem\s*\d+\.\d{2}\b", seg[20:], re.I)
    return seg[: 20 + e.start()] if e else seg


def parse(acc_date, body, ex):
    out = {"release_date": None, "date_source": None, "time_cue": None, "cue_source": None}
    lo = (pd.Timestamp(acc_date) - pd.Timedelta(days=45)).strftime("%Y-%m-%d"); ok = lambda d: d is not None and lo <= d <= acc_date
    it = item_text(body) if body else ""
    for pat, src, off in ((P1, "item_on_date", 0), (P1b, "item_verb_date", 0), (P2, "press_release_dated", 0)):
        for m in pat.finditer(it):
            d = dt(m, off)
            if ok(d): out.update(release_date=d, date_source=src); break
        if out["release_date"]: break
    if not out["release_date"] and ex:
        for m in P3.finditer(ex[:800]):
            d = dt(m)
            if ok(d): out.update(release_date=d, date_source="exhibit_dateline"); break
    txt = it + " " + (ex[:6000] if ex else "")
    a, b = AMC.search(txt), BMO.search(txt)
    if a and not b: out.update(time_cue="AMC", cue_source="text")
    elif b and not a: out.update(time_cue="BMO", cue_source="text")
    else:
        c = CALL.search(txt)
        if c:
            g = [x for x in c.groups() if x is not None]; hh = int(g[0]); pm = "p" in g[-1].lower()
            hr = hh + (12 if pm and hh != 12 else 0)
            if hr >= 16: out.update(time_cue="AMC", cue_source="call_time")
            elif hr <= 10: out.update(time_cue="BMO", cue_source="call_time")
    out["snippet"] = it[:400]
    return out


def fetch(row):
    cik, acc, doc, acc_date = row
    base = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace('-', '')}"
    body = get(f"{base}/{doc}") if doc else None; body = to_text(body) if body else ""
    r = parse(acc_date, body, None); r["n_req"] = 1
    if not r["release_date"] or not r["time_cue"]:
        idx = get(f"{base}/index.json"); r["n_req"] += 1; ex = None
        if idx:
            try:
                import json as _j
                items = _j.loads(idx)["directory"]["item"]
                cand = [x["name"] for x in items if re.search(r"ex[-_]?99|exhibit\s?99|dex99|ex99", x["name"], re.I) and x["name"].lower().endswith((".htm", ".html", ".txt"))]
                if cand: ex = get(f"{base}/{sorted(cand)[0]}"); r["n_req"] += 1; ex = to_text(ex) if ex else None
            except Exception: pass
        r2 = parse(acc_date, body, ex)
        for k in ("release_date", "date_source"):
            if not r[k] and r2[k]: r[k] = r2[k]
        if not r["time_cue"] and r2["time_cue"]: r["time_cue"], r["cue_source"] = r2["time_cue"], r2["cue_source"]
    r.update(cik=cik, accessionNumber=acc, fetched=bool(body)); return r


if __name__ == "__main__":
    EV = pd.read_parquet(f"{OUT}/earn_events.parquet"); EV = EV[EV.is_primary]
    raw = pd.read_parquet(f"{OUT}/sec_filings_raw.parquet", columns=["cik", "accessionNumber", "primaryDocument"]).drop_duplicates("accessionNumber")
    todo = EV.drop_duplicates("accessionNumber").merge(raw[["accessionNumber", "primaryDocument"]], on="accessionNumber", how="left")
    todo["acc_date"] = todo.accept_et.str[:10]
    done = pd.read_parquet(RAW) if os.path.exists(RAW) else pd.DataFrame(columns=["accessionNumber"])
    todo = todo[~todo.accessionNumber.isin(set(done.accessionNumber))]
    if len(sys.argv) > 1: todo = todo.sample(int(sys.argv[1]), random_state=1)          # pilot
    log("filings to fetch", len(todo), "done", len(done))
    rows = []; jobs = list(todo[["cik", "accessionNumber", "primaryDocument", "acc_date"]].itertuples(index=False, name=None))
    with cf.ThreadPoolExecutor(8) as ex:
        for i, r in enumerate(ex.map(fetch, jobs)):
            rows.append(r)
            if (i + 1) % 1000 == 0 or i + 1 == len(jobs):
                done = pd.concat([done, pd.DataFrame(rows)], ignore_index=True); done.to_parquet(RAW, index=False); rows = []
                log("fetched", i + 1, "release_date found", round(float(done.release_date.notna().mean()) * 100, 1), "%",
                    "time cue", round(float(done.time_cue.notna().mean()) * 100, 1), "%")
