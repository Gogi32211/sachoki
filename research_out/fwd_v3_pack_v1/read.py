"""FWD_V3_PACK_V1 — the sealed forward read. usage: backend/.venv/bin/python research_out/fwd_v3_pack_v1/read.py <seal16> interim|final
(--selftest: same pipeline on the SEEN window 2025-01-02..2025-09-30, prints only, writes nothing — proves the code before the forward read)"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(H, "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2")); sys.path.insert(0, H)
import numpy as np, pandas as pd
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SPEC = json.load(open(f"{H}/spec.json")); MODE = sys.argv[2]; SELF = "--selftest" in sys.argv
for f, want in SPEC["frozen"].items():
    assert hashlib.sha256(open(f"{H}/{f}", "rb").read()).hexdigest()[:16] == want, f
today = time.strftime("%Y-%m-%d")
if SELF:
    lo, hi, LED = "2025-01-02", "2025-09-30", None
else:
    w = SPEC["reads"][MODE]; lo, hi = SPEC["signals_from"], w["signals_to"]; LED = f"{H}/{MODE.upper()}_LEDGER.json"
    if today < w["read_on_or_after"]:
        sys.exit(f"too early: {MODE} read on or after {w['read_on_or_after']} (today {today})")
    if os.path.exists(LED):
        sys.exit(f"{MODE} already read: {LED}")
import multiprocessing as mp
from analytics.engine import Store
from analytics import paths
from book2 import verdict_v3
from frozen_defs import box_pos40, box_lower

st = Store.get(); N = st.N; days = np.asarray(st.days); ND = len(days); day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid)
B = pd.read_parquet(paths.BARS, columns=["ticker", "high", "low", "close"]); assert len(B) == N
gid = tid.astype(np.int64); h_, l_, c_ = (B[k].to_numpy(np.float64) for k in ("high", "low", "close")); TK = B.ticker.to_numpy(); del B
D = days[day]; win = (D >= lo) & (D <= hi)


def tr_work(rng):
    from frozen_tr_range import compute
    out = []
    for s, e in zip(starts[rng[0]:rng[1]], ends[rng[0]:rng[1]]):
        if not win[s:e].any():
            continue
        for i, x in enumerate(compute(h_[s:e], l_[s:e], c_[s:e])):
            if x and x.get("tr_dir") == "UP" and "SPRING" in (x.get("tr_ev") or []) and win[s + i]:
                out.append(s + i)
    return out


starts = np.r_[0, np.flatnonzero(TK[1:] != TK[:-1]) + 1]; ends = np.r_[starts[1:], len(TK)]
if __name__ == "__main__":
    pos = box_pos40(h_, l_, c_, gid); low = box_lower(h_, l_, c_, gid)
    cuts = np.linspace(0, len(starts), 49).astype(int)
    with mp.get_context("fork").Pool(6) as p:          # fork: children share the loaded arrays
        trs = np.array(sorted(x for r in p.map(tr_work, list(zip(cuts[:-1], cuts[1:]))) for x in r), np.int64)
    at = lambda n: np.asarray(st.atom_rows(n), np.int64)
    zr = at("EDGEP:ZRT")
    ARMS = {"A_ZR_in_BOX_lower": zr[pos[zr] == 0], "B_BOX_lower_first": np.flatnonzero(low), "C_TR_spring_up": trs,
            "D_CTX_BCT": at("CTX:BCT"), "E_CTX_LDP": at("CTX:LDP")}
    ARMS = {k: v[win[v]] for k, v in ARMS.items()}
    ARMS["POOLED"] = np.unique(np.concatenate(list(ARMS.values())))
    O = pd.read_parquet(paths.OUTCOMES, columns=["R_h20", "matured_h20"]); r = O.R_h20.to_numpy(float)
    ok = np.asarray(st.elig) & np.isfinite(r) & O.matured_h20.notna().to_numpy() & (O.matured_h20.fillna("9999").astype(str).to_numpy() <= today)
    n = np.bincount(day[ok], minlength=ND); s = np.bincount(day[ok], r[ok], minlength=ND); mu = np.divide(s, n, out=np.full(ND, np.nan), where=n > 0); M = r - mu[day]
    res = {"name": SPEC["name"], "seal": SEAL, "mode": "selftest" if SELF else MODE, "read_on": today, "lake_built": st.built, "window": [lo, hi], "arms": {}}
    for k, rows in ARMS.items():
        rr = rows[ok[rows]]
        alpha = SPEC["tests"]["alpha_pooled"] if k == "POOLED" else SPEC["tests"]["alpha_arm"]
        v = verdict_v3(r[rr], M[rr], D[rr], tid[rr], alpha) if len(rr) >= 20 else {"n": int(len(rr)), "verdict": "NULL", "note": "fewer than 20 matured events"}
        if len(rr) >= 20:
            m_ = v["mkt_mean"]; lb = v["block_bound"]; nd = v["days"]
            v["forward_verdict"] = "CONFIRMED" if (m_ >= 0.19 and lb > 0 and nd >= 100) else ("WEAK" if m_ >= 0.095 and m_ > 0 else ("STOP" if (MODE == "interim" and k == "POOLED" and m_ <= 0) else "NULL"))
        res["arms"][k] = v
        print(f"{k:22s} n {v.get('n')} days {v.get('days')} raw {v.get('raw_mean')} (med {v.get('raw_median')}, up {v.get('up')}%) M {v.get('mkt_mean')} lb {v.get('block_bound')} → {v.get('forward_verdict', v.get('verdict'))}")
    if LED:
        json.dump(res, open(LED, "w"), ensure_ascii=False, indent=1, default=str); print("written", LED)
