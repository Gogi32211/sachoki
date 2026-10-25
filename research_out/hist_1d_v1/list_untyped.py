import glob, gzip, json, os, collections
import pandas as pd
SRC = "/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d"
types = json.load(open("/Volumes/QUANT_RESEARCH/source_data/hist_1d/ticker_types.json"))
cnt = collections.Counter(); dvs = collections.Counter()
for p in sorted(glob.glob(f"{SRC}/*.json.gz")):
    df = pd.DataFrame(json.load(gzip.open(p)))[["T", "c", "v"]]
    m = (df.c >= 8) & (df.c * df.v >= 3e6) & ~df["T"].isin(types)
    cnt.update(df["T"][m]); 
    for t, v in zip(df["T"][m], (df.c * df.v)[m]): dvs[t] += v
U = [t for t, k in cnt.items() if k >= 20]
json.dump(U, open("/Volumes/QUANT_RESEARCH/source_data/hist_1d/untyped_liquid.json", "w"))
print("untyped symbols liquid >=20 days:", len(U))
