"""PHASE2_HIST_V1 helper — re-creates the GATES_HIST_V1 per-fire gate frame (hist 2004-21 + production 2021-26) by running
that study's own sealed code up to its evaluation step, and stores it for P2-4 (vetoes + size multipliers) and the
production side of P2-3 / P2-5. No outcome is read here beyond what GATES_HIST_V1 already computed.
usage: backend/.venv/bin/python research_out/phase2_hist_v1/gate_frame.py"""
import os, sys
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); SRC = f"{RO}/gates_hist_v1/run.py"
src = open(SRC).read(); cut = src.index("rng = np.random.default_rng(20261111)")
sys.argv = [SRC, "ff2aae76d8fda5c4"]; g = {"__file__": SRC, "__name__": "gates_hist_v1"}
exec(compile(src[:cut], SRC, "exec"), g)
HF, PF, log = g["HF"], g["PF"], g["log"]
HF.drop(columns=["i"]).to_parquet(f"{H}/gates_hist.parquet", index=False)
PF.drop(columns=["i"]).to_parquet(f"{H}/gates_prod.parquet", index=False)
log("stored", len(HF), len(PF))
