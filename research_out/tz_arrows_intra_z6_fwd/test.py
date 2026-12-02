"""Z6_1H_FWD_V1 forward read. usage: backend/.venv/bin/python research_out/tz_arrows_intra_z6_fwd/test.py <seal16> [--dry <from> <to>] [--interim]"""
import os, sys, json, hashlib, datetime, subprocess
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json")); ALPHA = 0.05 / 2 / SP["tests"]["k"]; RULE = json.load(open(f"{H}/rules_frozen.json"))
sys.path[:0] = [f"{ROOT}/backend", f"{RO}/protocol_v2"]
DRY = "--dry" in sys.argv; INTERIM = "--interim" in sys.argv
if DRY:
    i = sys.argv.index("--dry"); LO, HI = sys.argv[i + 1], sys.argv[i + 2]
else:
    LO, HI = SP["windows"]["FORWARD"][0], "2099-12-31"
    rd = "2027-12-31" if INTERIM else "2029-12-31"
    if datetime.date.today().isoformat() < rd:
        sys.exit(f"REFUSED: {'interim ' if INTERIM else ''}read date is {rd}")
OUTF = f"{H}/data/events_{'dry' if DRY else 'fwd'}.parquet"
subprocess.run([sys.executable, f"{H}/build_frozen.py", "1h", LO, HI, OUTF], check=True)
from analytics.engine import Store
from book2 import block_bound, day_bound
st = Store.get(); tid = np.asarray(st.tid); N = st.N
EV = pd.read_parquet(OUTF); EV = EV[(EV.code == "Z6") & np.isfinite(EV.EX) & np.isfinite(EV.r20)].reset_index(drop=True)
ev = EV.prev_row.to_numpy(np.int64); dd = EV.day.to_numpy(np.int64)
prevs = []
for k in range(1, 6):
    i2 = ev - k; ok = i2 >= 0; i3 = np.where(ok, i2, 0); prevs.append((i3, ok & (tid[i3] == tid[ev])))
buf = np.zeros(N, bool); score = np.zeros(len(ev), int)
for f in RULE["families"]:
    pres = np.zeros(len(ev), bool)
    for nm, win in f["members"]:
        if nm not in st.idx: continue
        rows = st.atom_rows(nm); buf[rows] = True; h = buf[ev].copy()
        if win != "t":
            for i3, okk in prevs: h |= okk & buf[i3]
        buf[rows] = False; pres |= h
    score += f["sign"] * pres
up = score >= 2; x0 = EV.EX.to_numpy(float)
cm = pd.Series(x0[~up]).groupby(dd[~up]).mean(); mu = cm.reindex(dd[up]).to_numpy(); k = np.isfinite(mu)
a = np.flatnonzero(up)[k]; x = x0[a] - mu[k]
out = {"events_Z6": int(len(ev)), "arrow_events": int(len(a)), "days": int(len(np.unique(dd[a]))), "tickers": int(len(np.unique(tid[ev[a]]))),
       "share": round(float(up.mean()), 4)}
if len(a) >= 30:
    dl = float(x.mean()); bb = block_bound(x, dd[a], ALPHA, side=1); db = day_bound(x, dd[a], ALPHA, side=1); rr = EV.r20.to_numpy(float)[a]
    if out["days"] < 200 or out["tickers"] < 100: v = "UNDERPOWERED"
    elif INTERIM or DRY: v = "DESCRIPTIVE (" + ("interim" if INTERIM else "dry") + ")"
    elif dl >= 0.19 and bb > 0: v = "CONFIRMED"
    elif dl >= 0.095 and db > 0: v = "WEAK"
    else: v = "NULL"
    out |= {"delta": round(dl, 3), "median_resid": round(float(np.median(x)), 3), "block_bound": round(bb, 3), "day_bound": round(db, 3),
            "raw": {"win%": round(float((rr > 0).mean() * 100), 1), "mean": round(float(rr.mean()), 2), "median": round(float(np.median(rr)), 2)},
            "monthly": pd.Series(x).groupby(pd.Series([str(st.days[d])[:7] for d in dd[a]]).to_numpy()).mean().round(2).to_dict(), "verdict": v}
else:
    out["verdict"] = "UNDERPOWERED (n<30)"
res = {"name": SP["name"], "seal": SEAL, "mode": "DRY" if DRY else ("INTERIM" if INTERIM else "READ"), "window": [LO, HI],
       "run": datetime.datetime.now().isoformat(timespec="seconds"), "H1": out}
print({k_: out.get(k_) for k_ in ("events_Z6", "arrow_events", "days", "tickers", "share", "delta", "block_bound", "verdict")})
fn = f"DRY_{LO}_{HI}.json" if DRY else (f"INTERIM_{datetime.date.today().isoformat()}.json" if INTERIM else f"READ_{datetime.date.today().isoformat()}.json")
json.dump(res, open(f"{H}/{fn}", "w"), indent=1, ensure_ascii=False); print("wrote", fn)
