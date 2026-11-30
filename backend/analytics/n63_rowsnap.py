"""N6.3 — nightly snapshot of the 🎚 row scores for the ROW_SCORE_FWD_V1 forward window (2026-11-30).

Why: the forward read recomputes scores at read time (2028) from marks that may drift until then, and data/ is a symlink to the
removable QUANT_RESEARCH SSD. This node freezes each forward day's scores AS PUBLISHED THAT NIGHT on the internal disk
(research_out/row_score_fwd_v1/snap/YYYY-MM.parquet), with a hash-chained manifest (MANIFEST.jsonl: day, bars, sha256 of the day's
rows, chain = sha256(prev chain + day sha), written_at). Append-only: a day is written once, never rewritten.
At read time research_out/row_score_fwd_v1/snap_check.py compares snapshot vs recompute (descriptive; the sealed verdict is unchanged).
Fails loudly (non-zero exit) on a broken chain or a failed write — a missing snapshot must never look like a written one.
Does not modify n61 (bound by the seal); reads its output only."""
import hashlib, json, os, sys, time
import pandas as pd
from . import paths
from .n61_rowscore import APP_OUT as SCORE_OUT

ROOT = os.path.dirname(paths.RESEARCH)
SNAP = os.path.join(ROOT, "research_out", "row_score_fwd_v1", "snap")
MAN = os.path.join(SNAP, "MANIFEST.jsonl")
LO, HI = "2026-12-01", "2027-11-30"


def _sha(df):
    return hashlib.sha256(df.to_csv(index=False).encode()).hexdigest()


def _manifest():
    if not os.path.exists(MAN):
        return []
    rows = [json.loads(l) for l in open(MAN) if l.strip()]
    prev = ""
    for r in rows:                                                    # verify the chain end-to-end every night
        want = hashlib.sha256((prev + r["sha"]).encode()).hexdigest()
        if r["chain"] != want:
            raise SystemExit(f"N6.3 MANIFEST chain broken at {r['day']} — snapshot tampered or corrupted, STOP")
        prev = r["chain"]
    return rows


def build(log=print):
    t0 = time.time(); os.makedirs(SNAP, exist_ok=True); M = _manifest()
    done = {r["day"] for r in M}; prev = M[-1]["chain"] if M else ""
    S = pd.read_parquet(SCORE_OUT, columns=["sym", "d", "A", "B", "C"], filters=[("d", ">=", LO), ("d", "<=", HI)])
    new = sorted(set(S.d) - done)
    new = [d for d in new if not done or d > max(done)]               # append-only: never back-fill a day before the last one
    if not new:
        log("N6.3 nothing new", f"(snapshotted {len(done)} days, window {LO}..{HI})"); return {"new": 0, "days": len(done)}
    for d in new:
        x = S[S.d == d].sort_values("sym").reset_index(drop=True)
        fn = os.path.join(SNAP, f"{d[:7]}.parquet")
        old = pd.read_parquet(fn) if os.path.exists(fn) else None
        out = pd.concat([old, x], ignore_index=True) if old is not None else x
        tmp = fn + ".tmp"; out.to_parquet(tmp, index=False); os.replace(tmp, fn)
        back = pd.read_parquet(fn); back = back[back.d == d].reset_index(drop=True)
        sha = _sha(x)
        if _sha(back) != sha:
            raise SystemExit(f"N6.3 read-back mismatch for {d} — snapshot not written, STOP")
        chain = hashlib.sha256((prev + sha).encode()).hexdigest()
        with open(MAN, "a") as f:
            f.write(json.dumps({"day": d, "bars": len(x), "sha": sha, "chain": chain, "written_at": time.strftime("%FT%T")}) + "\n")
        prev = chain; log("N6.3 snap", d, f"{len(x):,} bars", chain[:12])
    log("N6.3 done", f"+{len(new)} days", f"[{time.time()-t0:.0f}s]")
    return {"new": len(new), "days": len(done) + len(new)}


if __name__ == "__main__":
    build()
    sys.exit(0)
