"""POST-HOC DESCRIPTIVE (no verdict): test B conditioned on the next bar being 🔺, which is future
information for the 🔻💪 entry. The PIT comparison: ALL 🔻💪 bars (entry at their next open, whatever
happens next) vs 🔻💪→🔺 entries at the 🔺 bar's next open. Same control adjustment as run.py."""
import sys, runpy, numpy as np, pandas as pd
sys.argv = ["run.py", open(__import__("os").path.join(__import__("os").path.dirname(__import__("os").path.abspath(__file__)), "seal.txt")).read().strip()]
import io, contextlib
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    g = runpy.run_path(__import__("os").path.join(__import__("os").path.dirname(__import__("os").path.abspath(__file__)), "run.py"))
v, rs, ok, frame, F = g["v"], g["rs"], g["ok"], g["frame"], g["F"]
o, c = g["o"], g["c"]
revrs = (v == "rev") & rs & ok
A = frame(np.flatnonzero(revrs), "REVRS_ALL")
for bd in ("21-89", "8-21", "89+"):
    for w in ("MINE", "VERIFY"):
        a = A[(A.band == bd) & (A.w == w)]; e = F[(F.cell == "ADJ_RS") & (F.band == bd) & (F.w == w)]
        nxt = np.isin(a.i.to_numpy() + 1, e.i.to_numpy())
        print(f"${bd:6s} {w:6s} all 🔻💪 N {len(a):6d} adj {a.adj.mean():+.2f} raw {a.ret.mean():+.2f} | "
              f"🔻💪 followed by 🔺 ({nxt.mean()*100:.0f}%) adj {a.adj[nxt].mean():+.2f} · not followed adj {a.adj[~nxt].mean():+.2f} | "
              f"🔻💪→🔺 entered at 🔺 adj {e.adj.mean():+.2f} raw {e.ret.mean():+.2f}")
