"""13F stage 2: CUSIP → US ticker via OpenFIGI v3 mapping (public CUSIP codes only; no key → 10 ids / request, <= 25 requests / min).
Only CUSIPs with >= MIN_H holders in at least one period. Resumable cache panel/cusip_map.parquet.
Note: OpenFIGI returns the CURRENT listing of a CUSIP; renamed / delisted issues may map to today's ticker or to nothing."""
import os, sys, time, json, requests
import pandas as pd
D = "/Volumes/QUANT_RESEARCH/source_data/sec/form13f/panel"; MIN_H = int(sys.argv[1]) if len(sys.argv) > 1 else 10
G = pd.read_parquet(f"{D}/holdings_q.parquet", columns=["CUSIP", "holders", "name"])
want = G[G.holders >= MIN_H].groupby("CUSIP").name.first()
cache = f"{D}/cusip_map.parquet"; done = pd.read_parquet(cache) if os.path.exists(cache) else pd.DataFrame(columns=["CUSIP", "ticker", "exch", "sectype", "figi_name"])
todo = [c for c in want.index if c not in set(done.CUSIP) and len(c) == 9]
print("cusips wanted", len(want), "| cached", len(done), "| todo", len(todo), flush=True)
rows = done.to_dict("records"); t_last = 0
for i in range(0, len(todo), 10):
    batch = todo[i:i + 10]; wait = 2.5 - (time.time() - t_last)
    if wait > 0: time.sleep(wait)
    t_last = time.time()
    try:
        r = requests.post("https://api.openfigi.com/v3/mapping", json=[{"idType": "ID_CUSIP", "idValue": c, "exchCode": "US"} for c in batch], timeout=60)
    except Exception as e:
        print("err", type(e).__name__, flush=True); time.sleep(30); continue
    if r.status_code == 429: print("429 rate limit — sleeping 60 s", flush=True); time.sleep(60); continue
    if r.status_code != 200: print("http", r.status_code, flush=True); time.sleep(10); continue
    for c, res in zip(batch, r.json()):
        d = (res.get("data") or [{}])[0]
        rows.append({"CUSIP": c, "ticker": d.get("ticker"), "exch": d.get("exchCode"), "sectype": d.get("securityType"), "figi_name": d.get("name")})
    if (i // 10) % 40 == 0:
        pd.DataFrame(rows).to_parquet(cache, index=False); print(f"{i + len(batch)}/{len(todo)}", flush=True)
M = pd.DataFrame(rows); M.to_parquet(cache, index=False)
print("done", len(M), "| mapped", int(M.ticker.notna().sum()), flush=True)
