"""POST-HOC DESCRIPTIVE AUDIT (no verdict): does BASE add beyond what the book already has (⚖️ EVIDENCE, RS)?
Re-runs run.py deterministically for its arrays (same seed; the registered numbers reprint unchanged)."""
import os, sys, io, contextlib, runpy, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
sys.argv = ["run.py", open(os.path.join(H, "seal.txt")).read().strip()]
with contextlib.redirect_stdout(io.StringIO()):
    g = runpy.run_path(os.path.join(H, "run.py"))
F, evn, rung, top_bottom = g["F"], g["evn"], g["rung"], g["top_bottom"]
F["ev"] = evn[F.i.to_numpy()]
V = F[F.w == "VERIFY"]; M = F[F.w == "MINE"]
def tb(G, sc, top=5):
    r_ = rung(G[sc].to_numpy(), top); d, lo, hi = top_bottom(G, "adj", r_, top); return f"{d:+.2f} [{lo:+.2f},{hi:+.2f}] (top n {(r_ == top).sum()})"
for G, w in ((M, "MINE"), (V, "VERIFY")):
    G = G.copy(); G["evs"] = G.ev.clip(0, 5).astype(int)
    print(f"\n── {w}")
    print("  ⚖️ EVIDENCE alone ladder (rungs ≤1..5+)  top−bottom:", tb(G, "evs"))
    print("  RS alone (A7) with − without:", f"{G.adj[G.A7_rs_now].mean() - G.adj[~G.A7_rs_now].mean():+.2f}")
    print("  BASE within RS=true :", tb(G[G.A7_rs_now], "score"))
    print("  BASE within RS=false:", tb(G[~G.A7_rs_now], "score"))
    for lo_, hi_ in ((0, 1), (2, 3), (4, 9)):
        S = G[(G.ev >= lo_) & (G.ev <= hi_)]
        print(f"  BASE within ⚖️ {lo_}-{hi_}: {tb(S, 'score')}")
