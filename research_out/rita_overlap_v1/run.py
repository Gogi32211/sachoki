import sys, numpy as np, pandas as pd
sys.path.insert(0, "research_out/udn_confirm_v1")
from common import Book
Bk = Book(seed=1); n = Bk.n
base = Bk.liq & (Bk.D >= "2021-10-04")
key = pd.MultiIndex.from_arrays([Bk.tk, Bk.D])
def mask_from(df, tcol, dcol, pred):
    m = np.zeros(n, bool); sub = df[pred]
    ix = Bk.index_of(sub[tcol], sub[dcol]); ix = ix[np.isfinite(ix)].astype(np.int64); m[ix] = True; return m
F = pd.read_parquet("research_out/udn_confirm_v1/edge_fires.parquet")
fam = {"EDGE any": F.codes.str.len() > 0, "ZRT": F.codes.str.contains("ZRT"), "HB15": F.codes.str.contains("HB15"),
       "🧊CF": F.codes.str.contains("🧊CF"), "G3*": F.codes.str.contains("G3"), "WSH*": F.codes.str.contains("WSH"),
       "P55": F.codes.str.contains("P55"), "ATM": F.codes.str.contains("ATM"), "🕐DR": F.codes.str.contains("🕐DR"), "PAR": F.codes.str.contains("PAR")}
M = {k: mask_from(F, "ticker", "d", v.to_numpy()) for k, v in fam.items()}
ev = pd.read_parquet("data/evidence.parquet", columns=["ticker", "date", "ev_ax"]); ev["date"] = ev.date.astype(str).str[:10]
for a, nm in (("S", "⚖️S struct/coil"), ("C", "⚖️C CONF"), ("V", "⚖️V vol climax"), ("T", "⚖️T 🔄+"), ("M", "⚖️M 4H+1H echo"), ("A", "⚖️A ▽△"), ("Q", "⚖️Q EMA200+RS")):
    M[nm] = mask_from(ev, "ticker", "date", ev.ev_ax.fillna("").str.contains(a).to_numpy())
M["U-sig (EMA cross)"] = Bk.u_now.copy()
pd_ = pd.read_parquet("data/pd_seq.parquet"); pd_["date"] = pd_.date.astype(str).str[:10]
M["PU/PUP/PUU"] = mask_from(pd_, "ticker", "date", pd_.pd_bull.fillna("").str.len().to_numpy() > 0)
R = pd.read_parquet("data/rita_signals.parquet")
codes = ["BASE", "TEST", "LBR", "BRK", "BCONT", "TCPB", "TCR", "TCE", "TCBR", "PB", "RC", "PCONT", "CMP", "DCL", "4BR", "BR"]
rows = []
br = {k: float(v[base].mean()) for k, v in M.items()}
for c in codes:
    rm = mask_from(R, "ticker", "date", R.rita.str.split().apply(lambda z: c in z).to_numpy()) & base
    row = {"code": c, "n": int(rm.sum())}
    for k, v in M.items():
        row[k] = round(float(v[rm].mean()) / br[k], 2) if br[k] > 0 else None
    rows.append(row)
T = pd.DataFrame(rows).set_index("code")
pd.set_option("display.width", 250); pd.set_option("display.max_columns", 30)
print("base rates:", {k: round(v, 3) for k, v in br.items()})
print(T.T.to_string())
