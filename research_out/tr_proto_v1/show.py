import sys, json, duckdb, pandas as pd
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/research_out/tr_proto_v1")
from tr import run
con = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
for tk, lo, hi in (("RGTI", "2024-06-01", "2026-11-07"), ("AXTI", "2023-06-01", "2026-11-07")):
    df = con.execute(f"select date, any_value(open) AS open, any_value(high) AS high, any_value(low) AS low, any_value(close) AS close, any_value(volume) AS volume from bars where ticker='{tk}' and date between '{lo}' and '{hi}' group by date order by date").fetchdf()
    TRs, _ = run(df); print(f"\n===== {tk}: {len(df)} bars, {len(TRs)} TR")
    for r in TRs:
        evs = [e for e in r["events"] if not e[1].startswith("ST")]
        nst = sum(e[1].startswith("ST") for e in r["events"])
        print(f"{r['dir']:4s} anchor {r['anchor']} ext {r['ext']:.2f}@{r['ext_d']}  AR {r['ar']} (conf {r['ar_conf']})  box {r['lo']}-{r['hi']} ({r['w_atr']} ATR)  exit {r['exit']} {r['exit_dir']} → {r['hindsight']}  ST×{nst}")
        print("      ", evs)
