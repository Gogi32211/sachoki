"""N6.4 — nightly snapshot of the VETO_C1C3_FWD_V1 fires (2026-11-30): each forward day's C1 / C3 fires AS STAMPED THAT NIGHT
(PHYS / wyc marks are recomputed nightly, so a later recompute may differ). research_out/veto_c1c3_fwd_v1/snap/YYYY-MM.parquet
(arm, sym, d; ALL firing lake rows, eligibility not yet known) + hash-chained MANIFEST.jsonl; append-only; fails loudly on a broken chain or a failed read-back. Descriptive input
to read.py (snapshot vs recompute); arms come from the sealed arms.py (its sha is asserted by read.py)."""
import hashlib, json, os, sys, time
import numpy as np, pandas as pd
from . import paths
from .engine import Store

ROOT = os.path.dirname(paths.RESEARCH); STUDY = os.path.join(ROOT, "research_out", "veto_c1c3_fwd_v1")
SNAP = os.path.join(STUDY, "snap"); MAN = os.path.join(SNAP, "MANIFEST.jsonl")
LO, HI = "2026-12-01", "2028-11-30"


def _sha(df):
    return hashlib.sha256(df.to_csv(index=False).encode()).hexdigest()


def build(log=print):
    t0 = time.time(); os.makedirs(SNAP, exist_ok=True)
    sys.path.insert(0, STUDY); from arms import ARMS, fires
    M = [json.loads(l) for l in open(MAN) if l.strip()] if os.path.exists(MAN) else []; prev = ""
    for r in M:
        if r["chain"] != hashlib.sha256((prev + r["sha"]).encode()).hexdigest():
            raise SystemExit(f"N6.4 MANIFEST chain broken at {r['day']} — STOP")
        prev = r["chain"]
    last_done = M[-1]["day"] if M else ""
    st = Store.get()
    st.elig = np.ones(st.N, bool)   # a fresh bar is not lake-eligible until its 60-bar path exists → snapshot ALL firing rows that night;
                                    # read.py intersects with the (later) eligible recompute. Separate process: the backend's Store is untouched.
    days = [d for d in st.days if LO <= d <= HI and d > last_done]
    if not days:
        log("N6.4 nothing new", f"(snapshotted {len(M)} days)"); return {"new": 0}
    sym = pd.read_parquet(paths.OUTCOMES, columns=["sym"]).sym.to_numpy()
    for d in days:
        parts = [pd.DataFrame({"arm": a, "sym": sym[R], "d": d}) for a, t in ARMS.items() for R in [fires(st, t, d, d)]]
        x = pd.concat(parts, ignore_index=True).sort_values(["arm", "sym"]).reset_index(drop=True)
        fn = os.path.join(SNAP, f"{d[:7]}.parquet"); old = pd.read_parquet(fn) if os.path.exists(fn) else None
        out = pd.concat([old, x], ignore_index=True) if old is not None else x
        tmp = fn + ".tmp"; out.to_parquet(tmp, index=False); os.replace(tmp, fn)
        back = pd.read_parquet(fn); back = back[back.d == d].reset_index(drop=True); sha = _sha(x)
        if _sha(back) != sha:
            raise SystemExit(f"N6.4 read-back mismatch for {d} — STOP")
        chain = hashlib.sha256((prev + sha).encode()).hexdigest()
        with open(MAN, "a") as f:
            f.write(json.dumps({"day": d, "fires": {a: int((x.arm == a).sum()) for a in ARMS}, "sha": sha, "chain": chain,
                                "written_at": time.strftime("%FT%T")}) + "\n")
        prev = chain; log("N6.4 snap", d, {a: int((x.arm == a).sum()) for a in ARMS}, chain[:12])
    log("N6.4 done", f"+{len(days)} days [{time.time()-t0:.0f}s]"); return {"new": len(days)}


if __name__ == "__main__":
    build(); sys.exit(0)
