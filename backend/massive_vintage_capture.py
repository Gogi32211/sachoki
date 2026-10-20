"""Settlement-vintage capture for the MASSIVE source-maturity study (V60/V90/... calls).

One registered session, the FROZEN lineage (same 503 securities as the canonical ingest), the same
/v2/aggs 1m fetch, written APPEND-ONLY to ~/MASSIVE_DATA/settlement_vintages/<session>__V<lag>__<UTC>Z/
as payload gz + vintage.json (digests, states, lag). Operational checks only — this script computes
NOTHING about revisions (forbidden at a V60 call by MASSIVE_1M_SETTLEMENT_INCREMENTAL_STABILITY_V1
AMENDMENT_1). Every run is one paid vendor call and needs explicit user authorization on the day.
    usage: python massive_vintage_capture.py <session YYYY-MM-DD> <expected lag days> --authorized
The lag is COMPUTED from the UTC capture date and must equal the expected lag you pass, so a late
capture can never be labelled with the registered vintage name by accident.
"""
import os, sys, json, gzip, time, hashlib, datetime as dt
from concurrent.futures import ThreadPoolExecutor
HERE = os.path.dirname(os.path.abspath(__file__)); os.chdir(HERE); sys.path.insert(0, HERE)
import massive_ingest as MI
from massive_probe_run import api_key
from studio.mount_guard import require_external_volume
OUT_ROOT = os.path.expanduser("~/MASSIVE_DATA/settlement_vintages")


def main():
    session, expect_lag = sys.argv[1], int(sys.argv[2])
    if "--authorized" not in sys.argv:
        raise SystemExit("refusing: pass --authorized only after the user authorized THIS paid call")
    require_external_volume(purpose="settlement vintage capture")
    today = dt.datetime.now(dt.timezone.utc).date(); lag = (today - dt.date.fromisoformat(session)).days
    if lag != expect_lag:
        raise SystemExit(f"refusing: computed lag {lag} d != expected {expect_lag} d (label would be wrong)")
    ts = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ"); vid = f"{session}__V{lag}__{ts}"
    vdir = os.path.join(OUT_ROOT, vid); os.makedirs(OUT_ROOT, exist_ok=True)
    if os.path.exists(vdir):
        raise SystemExit("refusing: vintage dir exists (append-only)")
    MI.KEY = api_key(); lin = MI.lineage()
    work, not_yet, rev = [], [], {}
    for cur, meta in lin.items():
        tk = MI.ticker_for(meta["intervals"], session)
        if tk:
            work.append((tk, session)); rev[tk] = cur
        else:
            not_yet.append(cur)
    t0 = time.time(); bars, states, codes = {}, {}, {}
    with ThreadPoolExecutor(max_workers=MI.WORKERS) as ex:
        for tk, res, code, nxt in ex.map(MI.fetch, work):
            cur = rev.get(tk, tk); codes[str(code)] = codes.get(str(code), 0) + 1
            if code == 200 and res:
                bars[cur] = dict(massive_ticker=tk, results=res, truncated=bool(nxt)); states[cur] = "OBSERVED"
            else:
                bars[cur] = dict(massive_ticker=tk, results=[], http_status=code); states[cur] = "UNOBSERVED"
    for cur in not_yet:
        states[cur] = "NOT_YET_REGULAR_WAY"
    blob = json.dumps(dict(session=session, adjusted=True, source="massive /v2/aggs 1m", securities=bars),
                      separators=(",", ":")).encode()
    gz = gzip.compress(blob, 6); os.makedirs(vdir)
    with open(os.path.join(vdir, f"{session}.json.gz"), "wb") as f:
        f.write(gz)
    man = dict(vintage_id=vid, session_date=session, lag_days=lag, label=f"V{lag}", registered_vintage_name=f"V{expect_lag}",
               retrieval_timestamp=dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
               source_family="massive /v2/aggs 1m", lineage="MASSIVE_TICKER_LINEAGE_V6 (FROZEN)", securities=len(lin),
               payload_digest=hashlib.sha256(gz).hexdigest(), bytes=len(gz), uncompressed_bytes=len(blob),
               rows=sum(len(v["results"]) for v in bars.values()),
               observed=sum(1 for v in states.values() if v == "OBSERVED"),
               unobserved=sum(1 for v in states.values() if v == "UNOBSERVED"),
               not_yet_regular_way=len(not_yet), truncated=[k for k, v in bars.items() if v.get("truncated")],
               http_status_counts=codes, elapsed_s=round(time.time() - t0),
               role="SETTLEMENT_VINTAGE",
               primary_use="SOURCE_MATURITY_STUDY_ONLY (R(V_lower -> V_upper) at the registered evaluation date; nothing computed at capture)",
               governing="MASSIVE_1M_SETTLEMENT_INCREMENTAL_STABILITY_V1 3db71977c83452fa + AMENDMENT_1 5922c691bf2f6757"
                         + (" + AMENDMENT_2" if lag != 60 else ""),
               states=states)
    with open(os.path.join(vdir, "vintage.json"), "w") as f:
        json.dump(man, f, indent=1)
    print(json.dumps({k: v for k, v in man.items() if k != "states"}, indent=1))


if __name__ == "__main__":
    main()
