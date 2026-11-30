"""N6.5 — nightly snapshot of ZONE_BREAK_VETO_FWD_V1 breakout events (2026-11-30): each forward day's HV-zone breakouts with their veto
flags AS DETECTED THAT NIGHT, from the sealed detect.py. research_out/zone_break_veto_fwd_v1/snap/YYYY-MM.parquet + hash-chained
MANIFEST.jsonl; append-only; fails loudly on a broken chain or a failed read-back. All lake rows (eligibility is known only later)."""
import hashlib, json, os, sys, time
import pandas as pd
from . import paths
from .engine import Store
ROOT = os.path.dirname(paths.RESEARCH); STUDY = os.path.join(ROOT, "research_out", "zone_break_veto_fwd_v1")
SNAP = os.path.join(STUDY, "snap"); MAN = os.path.join(SNAP, "MANIFEST.jsonl"); LO, HI = "2026-12-01", "2028-11-30"


def build(log=print):
    t0 = time.time(); os.makedirs(SNAP, exist_ok=True); sys.path.insert(0, STUDY); from detect import events
    M = [json.loads(x) for x in open(MAN) if x.strip()] if os.path.exists(MAN) else []; prev = ""
    for r in M:
        if r["chain"] != hashlib.sha256((prev + r["sha"]).encode()).hexdigest(): raise SystemExit(f"N6.5 chain broken at {r['day']} — STOP")
        prev = r["chain"]
    last_done = M[-1]["day"] if M else ""; st = Store.get()
    days = [d for d in st.days if LO <= d <= HI and d > last_done]
    if not days: log("N6.5 nothing new", f"(snapshotted {len(M)} days)"); return {"new": 0}
    E = events(st, days[0], days[-1])
    for d in days:
        x = (E[E.d == d] if len(E) else pd.DataFrame(columns=["sym", "d", "top", "width_pct", "dist_pct", "close", "WIDE", "PRICE", "EXT", "VETO"]))
        x = x.drop(columns=["row"], errors="ignore").sort_values("sym").reset_index(drop=True)
        fn = os.path.join(SNAP, f"{d[:7]}.parquet"); old = pd.read_parquet(fn) if os.path.exists(fn) else None
        out = pd.concat([old, x], ignore_index=True) if old is not None and len(old) else x
        tmp = fn + ".tmp"; out.to_parquet(tmp, index=False); os.replace(tmp, fn)
        back = pd.read_parquet(fn); back = back[back.d == d].reset_index(drop=True)
        sha = hashlib.sha256(x.to_csv(index=False).encode()).hexdigest()
        if len(x) and hashlib.sha256(back.to_csv(index=False).encode()).hexdigest() != sha: raise SystemExit(f"N6.5 read-back mismatch {d} — STOP")
        chain = hashlib.sha256((prev + sha).encode()).hexdigest()
        with open(MAN, "a") as f:
            f.write(json.dumps({"day": d, "breakouts": int(len(x)), "veto": int(x.VETO.sum()) if len(x) else 0, "sha": sha, "chain": chain,
                                "written_at": time.strftime("%FT%T")}) + "\n")
        prev = chain; log("N6.5 snap", d, len(x), chain[:12])
    log("N6.5 done", f"+{len(days)} days [{time.time()-t0:.0f}s]"); return {"new": len(days)}


if __name__ == "__main__":
    build(); sys.exit(0)
