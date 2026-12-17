"""EDGE_FIRES_TRADED (2026-12-17, user ✅ "edge-ebis signalebi gadaitvale axal dReebzec").
The 20-year Edge fires (edge_hist_v1 / edge_hist_v2, both sealed) were produced by edge_replay._pull, whose floor `close >= 5` ran on
the hist DB's split-ADJUSTED close — bars of later splitters (NVDA, NFLX …) under an adjusted $5 never got fires. This script runs
the SAME producer code (each study's run.py up to its fires.parquet line, executed verbatim except: no seal assert, the floor becomes
`adjusted OR as-traded close >= 5`) and keeps ONLY fires on bars the old floor excluded (adjusted close < 5). The sealed fires files
are not touched; the lake's N2.1 adds research_out/edge_fires_traded/fires_added.parquet.
usage: backend/.venv/bin/python research_out/edge_fires_traded/run.py v1|v2"""
import os, sys, time, inspect, textwrap
import pandas as pd, duckdb
V = sys.argv[1]; assert V in ("v1", "v2")
HERE = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(HERE)
SRC = f"{RO}/edge_hist_{V}/run.py"
TRADED = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/traded_px.parquet"
code = open(SRC).read()
cut = 'FIRES.to_parquet(f"{H}/fires.parquet")'; assert cut in code
code = code.split(cut)[0]
a = 'SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL'; assert a in code
code = code.replace(a, "pass")
v = """c.execute(f"CREATE VIEW bars AS SELECT * FROM h.bars WHERE date BETWEEN DATE '{lo_}' AND DATE '{hi_}'"); return c"""; assert v in code
code = code.replace(v, """c.execute(f"CREATE VIEW bars AS SELECT b.*, t.c_px FROM h.bars b LEFT JOIN (SELECT k, d, c_px FROM read_parquet('""" + TRADED +
                    """') WHERE d BETWEEN '{lo_}' AND '{hi_}') t ON t.k = b.ticker AND t.d = CAST(b.date AS VARCHAR)[1:10] WHERE b.date BETWEEN DATE '{lo_}' AND DATE '{hi_}'"); return c""")
patch = '''
_src = textwrap.dedent(inspect.getsource(er._pull))
assert "WHERE close >= 5 AND" in _src
_src = _src.replace("WHERE close >= 5 AND", "WHERE (close >= 5 OR coalesce(c_px, 0) >= 5) AND")
_ns = {}; exec(_src, er.__dict__, _ns); er._pull = _ns["_pull"]
'''
t = "COL = {nm: col for nm, col in er.SETUPS}; TCOLS = [COL[n] for n in TEST]"; assert t in code
code = code.replace(t, "COL = {nm: col for nm, col in er.SETUPS}; MISSING = [n for n in TEST if n not in COL]; TEST = [n for n in TEST if n in COL]; "
                       "TCOLS = [COL[n] for n in TEST]; print('setups no longer in edge_replay (skipped):', MISSING, flush=True)")
code = code.replace("FIRES = []\nfor lo_, hi_, k0, k1 in CHUNKS:", patch + "\nFIRES = []\nfor lo_, hi_, k0, k1 in CHUNKS:", 1)
assert "coalesce(c_px, 0) >= 5" in code
g = {"__file__": SRC, "__name__": "edge_fires_traded", "textwrap": textwrap, "inspect": inspect}
sys.argv = [SRC, "x"]
exec(compile(code, SRC, "exec"), g)
F = g["FIRES"]
F = pd.concat(F, ignore_index=True).drop_duplicates() if isinstance(F, list) else F
F.to_parquet(f"{HERE}/fires_all_{V}.parquet", index=False)              # full run kept, so the filter below can be redone cheaply
# keep only bars the OLD floor excluded: adjusted close < 5 in the hist DB
c = duckdb.connect(); c.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
c.register("F", F[["ticker", "d"]].drop_duplicates())
low = c.execute("""SELECT F.ticker, F.d FROM F JOIN (SELECT ticker, CAST(date AS VARCHAR)[1:10] d, min(close) AS cl FROM h.bars
                   WHERE universe <> 'index' GROUP BY 1, 2) b ON b.ticker = F.ticker AND b.d = F.d WHERE b.cl < 5""").fetchdf()
key = set(zip(low.ticker, low.d))
A = F[[k in key for k in zip(F.ticker, F.d)]].copy()
A["src"] = f"edge_hist_{V}"
A.to_parquet(f"{HERE}/fires_added_{V}.parquet", index=False)
print(f"{V}: all fires {len(F):,} · on bars below the adjusted $5 floor {len(A):,} · tickers {A.ticker.nunique()} ·",
      A.setup.value_counts().head(12).to_dict(), flush=True)
