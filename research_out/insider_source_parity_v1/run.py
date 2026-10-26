"""INSIDER_SOURCE_PARITY_V1 — do the Massive Form 4 store and the SEC quarterly archives give the same INSIDER_FORWARD
events (F1 cluster / F2 CEO-CFO / F3 day total) on a SEEN window (2025-01-01 .. 2026-03-31, both sources present)?
Data plumbing only — no outcome is read. Decides whether the sealed forward read may take its events from Massive."""
import os, sys, json
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import insider_forward as IF
D0, D1 = "2025-01-01", "2026-03-31"
S = IF.events(IF.load_purchases(), D0, D1); M = IF.events(IF.load_purchases_massive(), D0, D1)
out = {}
for k in ("F1", "F2", "F3"):
    a, b = S[k], M[k]; inter = len(a & b)
    out[k] = {"sec": len(a), "massive": len(b), "both": inter, "recall_of_sec": round(inter / max(len(a), 1), 4),
              "precision_vs_sec": round(inter / max(len(b), 1), 4)}
json.dump(out, open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "RESULT.json"), "w"), indent=1)
print(json.dumps(out, indent=1))
