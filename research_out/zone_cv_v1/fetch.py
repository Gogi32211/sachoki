"""ZONE_CV_V1 data fetch (outcome-free): bar_signals for the frozen holdout, trimmed to the fields 🤝 and 🏛 TR need.
usage (repo root, backend running): nice -n 15 backend/.venv/bin/python research_out/zone_cv_v1/fetch.py"""
import json, os, sys, time, urllib.request, urllib.parse
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
import convergence_frozen as CV  # noqa: E402
KEEP = {"date", "open", "high", "low", "close", "volume", "rsi", "anat_rs", "turn_pct", "ev_n", "ls_pct", "conf", "conf_ext"}
KEEP |= {f for fs in CV.ROWF.values() for f in fs}
os.makedirs(f"{H}/cache", exist_ok=True)
HO = json.load(open(f"{H}/holdout.json"))["holdout"]; t0 = time.time()
for k, p in enumerate(HO):
    fn = f"{H}/cache/{p['ticker']}.json"
    if os.path.exists(fn):
        continue
    try:
        B = json.loads(urllib.request.urlopen(f"http://127.0.0.1:8080/api/bar_signals/{urllib.parse.quote(p['ticker'])}?tf=1d&bars=1250&universe={p['universe']}", timeout=600).read())
    except Exception as e:
        print("fail", p["ticker"], e, flush=True); continue
    out = []
    for b in B:
        r = {k2: b.get(k2) for k2 in KEEP if b.get(k2) not in (None, [], "")}
        r.update({k2: v for k2, v in b.items() if k2.startswith("tr_")})
        if b.get("seq_ctx"): r["seq_ctx"] = {"dir": b["seq_ctx"].get("dir")}
        if b.get("seq_ens"): r["seq_ens"] = {"dir": b["seq_ens"].get("dir")}
        out.append(r)
    json.dump(out, open(fn, "w"))
    if k % 50 == 49:
        print(f"{k + 1}/{len(HO)} {time.time() - t0:.0f}s", flush=True)
print("done", len(os.listdir(f"{H}/cache")))
