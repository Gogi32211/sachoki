"""Where the analytics lake lives and where its inputs come from (one place, so a move of the SSD is one edit)."""
import os
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))          # repo root
BACKEND = os.path.join(ROOT, "backend")
RESEARCH = os.path.join(ROOT, "research_out")
LAKE = os.environ.get("ANALYTICS_LAKE", "/Volumes/QUANT_RESEARCH/source_data/analytics_lake")
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"      # rename-stitched 2003-26 (Book21)
HIST_DB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"          # 20-y engine marks
PROD_DB = os.path.join(ROOT, "data", "studio_analytics.duckdb")                               # app DB (read-only, backend holds the writer)

BARS = os.path.join(LAKE, "bars_1d.parquet")
MARKS_DIR = os.path.join(LAKE, "marks")
OUTCOMES = os.path.join(LAKE, "outcomes.parquet")
CONTRACT = os.path.join(LAKE, "contract")
RUNS = os.path.join(LAKE, "runs.jsonl")


def ensure():
    for p in (LAKE, MARKS_DIR, CONTRACT):
        os.makedirs(p, exist_ok=True)
