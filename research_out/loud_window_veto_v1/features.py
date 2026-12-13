"""LOUD_WINDOW_VETO_V1 — features only, NO outcome is read (no R2 / A2 / M2 / forward return is touched).
Events = Edge fires from the analytics lake (EDGE:<setup> atoms = hist 2004-21; EDGEP:<code> = prod 2021→, descriptive), grouped into base
families (variants merged, 🟡watch setups excluded), one row per (family, ticker, day). Kept only when the fire bar has NO vol-extreme
suppressor (sig_bias_dn | sig_vol_5x | sig_vol_10x | sig_vol_20x — the live Brain gate_vol_adjacency kills those already).
LOUD window (K2 of BIG_MOVE_ANATOMY_V1): any of SC, VOL7 VB2, VOL7 M4·σ3 / M5·σ3-5 / M6·σ6, G3-V gap-range, 🏛 TR BC / BC…, 📈E1 ER
(earnings reaction) in the lake bars t−9 … t (the fire bar included).
→ data/events.parquet, data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/loud_window_veto_v1/features.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, pyarrow.parquet as pq  # noqa: E401
from analytics import paths  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
LA = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"
FAM = [  # (family, group, prefixes) — group: bottom = dip / reversal setups (H2), other, loud = needs a loud bar by definition (reported apart)
    ("Coil-Floor", "bottom", ["🧊Coil-Floor"]), ("QZ-Capit", "bottom", ["QZ-Capit"]), ("T1-CapBounce", "bottom", ["T1-CapBounce"]),
    ("Cluster/Confluence", "bottom", ["🎯Cluster", "🎯Confluence"]), ("RS-Dip", "bottom", ["🎯T1-RS-Dip", "🎯T3-RS-Dip"]),
    ("Z-Absorb", "bottom", ["Z-Absorb"]), ("D+L1", "bottom", ["D+L1"]), ("Washout", "bottom", ["Washout"]), ("H1-bottom", "bottom", ["H1-bottom"]),
    ("Spring", "bottom", ["Spring"]), ("RSI-Div", "bottom", ["📐RSI-Div"]), ("DualReclaim", "bottom", ["🔄DualReclaim"]),
    ("FailedBear", "bottom", ["FailedBear"]),
    ("Atomic", "other", ["Atomic"]), ("G3-gap", "other", ["G3-gap"]), ("G3-chain", "other", ["G3→G3", "G3+RL", "G3→L46"]),
    ("Zone-Retest", "other", ["Zone-Retest", "ZRT🟢"]), ("HighBase-15mDip", "other", ["HighBase-15mDip"]), ("P55", "other", ["P55"]),
    ("Parabola", "other", ["Parabola"]), ("Engulf", "other", ["Engulf-Abs", "Engulf-L46"]), ("L43-TRIPLE", "other", ["L43-TRIPLE", "L43🔵dwell"]),
    ("Z11-T11", "other", ["Z11-T11"]), ("RTB-Base", "other", ["RTB-Base🏆RS", "RTB-Base🕐DR", "RTB-Base🧊CONSO", "RTB-Base🧱OB"]),
    ("LEAD-in-LAG", "other", ["🥇"]), ("L34→L34", "other", ["🏆L34→L34"]), ("Sandwich", "other", ["🥪"]), ("T1G-NB", "other", ["🪨"]),
    ("G3-Abs", "loud", ["⚡G3-Abs", "G3-Abs"]), ("SC-seq", "loud", ["NS→SC", "ND→SC→L46", "L34camp→REV"]), ("StopVol", "loud", ["🎬StopVol"]),
]
LOUD_VARIANT = ("🌀SC", "💥vol")               # variants defined by a loud bar → group "loud"
PROD = {"🧊CF": "Coil-Floor", "QZC": "QZ-Capit", "CAP": "T1-CapBounce", "🎯3": "Cluster/Confluence", "🎯4": "Cluster/Confluence", "🎯T1RS": "RS-Dip",
        "🎯T3RS": "RS-Dip", "💤ZAT": "Z-Absorb", "D+L1": "D+L1", "WSH": "Washout", "WSH🔎": "Washout", "WSH💥": "Washout", "WSH🔎💥": "Washout",
        "H1B": "H1-bottom", "SPR": "Spring", "🔄DR": "DualReclaim", "⚔️FBT": "FailedBear", "ATM": "Atomic", "ATMR": "Atomic", "G3": "G3-gap",
        "G3²": "G3-chain", "G3²RL🟡": None, "G3RL": "G3-chain", "G3L46": "G3-chain", "ZRT": "Zone-Retest", "ZRT🟢": "Zone-Retest", "HB15": "HighBase-15mDip",
        "P55": "P55", "PAR": "Parabola", "ENG": "Engulf", "EL46": "Engulf", "L43": "L43-TRIPLE", "L43🔇": "L43-TRIPLE", "Z11": "Z11-T11",
        "🥇G3": "LEAD-in-LAG", "🥇G3A": "LEAD-in-LAG", "🥇L43": "LEAD-in-LAG", "🏆L34C": "L34→L34", "💠L34C": "L34→L34", "🥪SAND": "Sandwich",
        "🪨GNB": "T1G-NB", "🪨+L34": "T1G-NB", "⚡G3A": "G3-Abs", "NSSC": "SC-seq", "SC46": "SC-seq", "🎬SVC": "StopVol"}
LOUD = ["sig_sc", "v4:sc", "T|VOL7|vol7_vb2", "v4:vol7_vb2", "T|VOL7|vol7_label=M4·σ3", "T|VOL7|vol7_label=M5·σ3", "T|VOL7|vol7_label=M5·σ4",
        "T|VOL7|vol7_label=M5·σ5", "T|VOL7|vol7_label=M6·σ6", "bar_gap_range:G3-V", "T|🏛 TR|BC", "T|🏛 TR|BC…", "T|📈E1|ER"]
SUPP = ["sig_bias_dn", "sig_vol_5x", "sig_vol_10x", "sig_vol_20x"]

meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; nrows = np.array(meta["nrows"], np.int64)
indptr = np.load(f"{LA}/indptr.npy"); rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r")
LT = pq.read_table(paths.BARS, columns=["ticker", "d", "close", "atr_14"]).to_pandas(); NL = len(LT)
code = LT.ticker.astype("category").cat.codes.to_numpy()
st_ = np.r_[0, np.flatnonzero(code[1:] != code[:-1]) + 1]; lstart = np.repeat(st_, np.diff(np.r_[st_, NL]))
def rows_of(nm):
    j = names.index(nm); return np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])
def mask_of(nms):
    m = np.zeros(NL, bool)
    for nm in nms:
        if nm in names: m[rows_of(nm)] = True
    return m
loud_any = mask_of(LOUD); cs = np.r_[0, np.cumsum(loud_any, dtype=np.int32)]
li = np.arange(NL); loud10 = (cs[li + 1] - cs[np.maximum(li - 9, lstart)]) > 0
supp = mask_of(SUPP)
comp = {nm: mask_of([nm]) for nm in ["sig_sc", "T|VOL7|vol7_vb2", "T|VOL7|vol7_label=M6·σ6", "bar_gap_range:G3-V", "T|🏛 TR|BC", "T|📈E1|ER"]}
comp10 = {k: (np.r_[0, np.cumsum(v, dtype=np.int32)][li + 1] - np.r_[0, np.cumsum(v, dtype=np.int32)][np.maximum(li - 9, lstart)]) > 0 for k, v in comp.items()}
log("lake rows", NL, "loud10 share", round(float(loud10.mean()), 3))

ev = []
for nm in names:
    if nm.startswith("EDGE:") and "🟡" not in nm:
        base = nm[5:]
        fam = next(((f, g) for f, g, pre in FAM if any(base.startswith(p) for p in pre)), None)
        if fam is None: continue
        grp = "loud" if any(v in base for v in LOUD_VARIANT) else fam[1]
        ev.append(pd.DataFrame({"lk": rows_of(nm), "family": fam[0], "group": grp, "src": "hist", "atom": nm}))
    elif nm.startswith("EDGEP:"):
        f = PROD.get(nm[6:])
        if not f: continue
        g = next(g for ff, g, _ in FAM if ff == f)
        ev.append(pd.DataFrame({"lk": rows_of(nm), "family": f, "group": "loud" if "💥" in nm else g, "src": "prod", "atom": nm}))
E = pd.concat(ev, ignore_index=True)
# one row per (family, src, lake row); a fire is "loud-by-design" if ANY of its atoms that day is a loud variant
E["is_loud_var"] = E.group == "loud"
E = E.groupby(["family", "src", "lk"], as_index=False).agg(group=("group", lambda s: "loud" if (s == "loud").any() else s.iloc[0]), atoms=("atom", lambda s: "|".join(sorted(set(s)))))
lk = E.lk.to_numpy()
E["ticker"] = LT.ticker.to_numpy()[lk]; E["d"] = LT.d.astype(str).to_numpy()[lk]
E["supp_t"] = supp[lk]; E["loud10"] = loud10[lk]
for k, v in comp10.items(): E[f"c10:{k}"] = v[lk]
E["atr_pct"] = (LT.atr_14.to_numpy(float) / LT.close.to_numpy(float))[lk] * 100; E["close"] = LT.close.to_numpy(float)[lk]
log("fires", len(E), "by src", E.src.value_counts().to_dict(), "supp_t share", round(float(E.supp_t.mean()), 3))
# overlap first test (a): of the loud-window fires, how many does the live vol-extreme gate already kill on the fire bar?
L = E[E.loud10]
meta_out = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "fires": int(len(E)), "loud10_share": round(float(E.loud10.mean()), 4),
            "OVERLAP_loud_fires_already_killed_by_vol_extreme": round(float(L.supp_t.mean()), 4),
            "by_family": E.groupby("family").size().to_dict(), "by_group": E.groupby(["src", "group"]).size().astype(int).to_dict()}
meta_out["by_group"] = {f"{a}|{b}": int(v) for (a, b), v in meta_out["by_group"].items()}
E = E[~E.supp_t].reset_index(drop=True)                        # the population the Brain actually considers
meta_out["fires_after_live_gate"] = int(len(E)); meta_out["loud10_share_after_gate"] = round(float(E.loud10.mean()), 4)
E.to_parquet(f"{H}/data/events.parquet")
json.dump(meta_out, open(f"{H}/data/meta.json", "w"), indent=1, ensure_ascii=False)
print(json.dumps(meta_out, indent=1, ensure_ascii=False)); log("done")
