"""ROW_SCORE_FWD_V1 — snapshot integrity + drift check (DESCRIPTIVE; added 2026-11-30 after the seal, changes no verdict rule).
usage: backend/.venv/bin/python research_out/row_score_fwd_v1/snap_check.py [--snap DIR]

1. every snapshot day's rows hash to the MANIFEST sha, and the MANIFEST chain is intact (else STOP, exit 1);
2. coverage: forward days present in data/row_score.parquet but never snapshotted, and the snapshot lag (written_at − day);
3. drift: per score, share of (sym, d) whose recomputed score == the score published that night, and bars added / dropped.
Run it beside read.py at the interim (≥ 2027-07-01) and final (≥ 2028-01-03) reads and report it next to the verdict."""
import hashlib, json, os, sys
import pandas as pd

H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
SNAP = sys.argv[sys.argv.index("--snap") + 1] if "--snap" in sys.argv else os.path.join(H, "snap")
MAN = os.path.join(SNAP, "MANIFEST.jsonl")
if not os.path.exists(MAN):
    print("NO_SNAPSHOT — the manifest does not exist (node N6.3 never wrote a day)"); sys.exit(2)

rows = [json.loads(l) for l in open(MAN) if l.strip()]; prev = ""; bad = []
for r in rows:
    want = hashlib.sha256((prev + r["sha"]).encode()).hexdigest()
    if r["chain"] != want: print("CHAIN BROKEN at", r["day"]); sys.exit(1)
    prev = r["chain"]
P = pd.concat([pd.read_parquet(os.path.join(SNAP, f)) for f in sorted(os.listdir(SNAP)) if f.endswith(".parquet")], ignore_index=True)
for r in rows:
    x = P[P.d == r["day"]].sort_values("sym").reset_index(drop=True)
    if hashlib.sha256(x.to_csv(index=False).encode()).hexdigest() != r["sha"]: bad.append(r["day"])
if bad: print("CONTENT ≠ MANIFEST on", bad); sys.exit(1)
days = [r["day"] for r in rows]; lo, hi = days[0], days[-1]
lag = pd.Series([(pd.Timestamp(r["written_at"][:10]) - pd.Timestamp(r["day"])).days for r in rows])
S = pd.read_parquet(os.path.join(ROOT, "data", "row_score.parquet"), columns=["sym", "d", "A", "B", "C"],
                    filters=[("d", ">=", lo), ("d", "<=", hi)])
miss = sorted(set(S.d) - set(days))
m = P.merge(S, on=["sym", "d"], how="outer", suffixes=("_snap", "_now"), indicator=True)
both = m[m._merge == "both"]
out = {"snapshot_days": len(days), "window": [lo, hi], "chain": "OK", "content": "OK", "days_not_snapshotted": miss,
       "lag_days": {"median": float(lag.median()), "max": int(lag.max()), "late_gt_3": int((lag > 3).sum())},
       "bars_only_in_snapshot": int((m._merge == "left_only").sum()), "bars_only_now": int((m._merge == "right_only").sum()),
       "same_score_pct": {s: round(float((both[s + "_snap"] == both[s + "_now"]).mean() * 100), 3) for s in "ABC"}}
print(json.dumps(out, indent=1, ensure_ascii=False))
json.dump(out, open(os.path.join(H, "SNAP_CHECK.json"), "w"), indent=1, ensure_ascii=False)
