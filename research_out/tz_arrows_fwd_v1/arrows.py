"""TZ arrows (frozen rules.json) computed on the analytics lake: for every bar whose zone_pcross TZ code is in rules.codes → 'up' / 'dn'.
Causal (atoms on t or t-5..t; the TZ code of t). Used by build.py (nightly store for the app) and by the forward test."""
import os, json
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
RULES = json.load(open(os.path.join(H, "rules.json")))


def compute(st, paths, since=None):
    """→ DataFrame(row, sym, d, code, arrow) for coded bars (arrow ∈ {up, dn, ''}); since = ISO date to limit rows."""
    N = st.N; tid = np.asarray(st.tid)
    B = pd.read_parquet(paths.BARS, columns=["sym", "d"])
    sym = B.sym.astype(str).str.split("~").str[0].to_numpy(); dd = B.d.astype(str).str[:10].to_numpy(); del B
    zz = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz"])
    zz = zz[zz.tz.astype(str).isin(RULES["codes"])]; zz["sym"] = zz.sym.astype(str).str.split("~").str[0]; zz["d"] = zz.d.astype(str).str[:10]
    if since: zz = zz[zz.d >= since]
    key = pd.DataFrame({"sym": sym, "d": dd, "i": np.arange(N)})
    if since: key = key[key.d >= since]
    j = key.merge(zz[["sym", "d", "tz"]], on=["sym", "d"]).drop_duplicates("i")
    ev = j.i.to_numpy(np.int64)
    prevs = []
    for k in range(1, 6):
        i2 = ev - k; ok = i2 >= 0; i3 = np.where(ok, i2, 0); prevs.append((i3, ok & (tid[i3] == tid[ev])))
    buf = np.zeros(N, bool)
    def any_of(lst):
        out = np.zeros(len(ev), bool)
        for nm, win in lst:
            if nm not in st.idx: continue
            rows = st.atom_rows(nm); buf[rows] = True; h = buf[ev]
            if win != "t":
                h = h.copy()
                for i3, okk in prevs: h |= okk & buf[i3]
            buf[rows] = False; out |= h
        return out
    def count_of(lst):
        out = np.zeros(len(ev), np.int16)
        for nm, win in lst:
            if nm not in st.idx: continue
            rows = st.atom_rows(nm); buf[rows] = True; h = buf[ev]
            if win != "t":
                h = h.copy()
                for i3, okk in prevs: h |= okk & buf[i3]
            buf[rows] = False; out += h
        return out
    nd_, nu_ = count_of(RULES["dn"]), count_of(RULES["up"])
    kd, ku, kx = RULES.get("dn_min", 1), RULES.get("up_min", 1), RULES.get("up_dn_max", 99)
    arrow = np.where(nd_ >= kd, "dn", np.where((nu_ >= ku) & (nd_ <= kx), "up", ""))
    return pd.DataFrame({"row": ev, "sym": j.sym.to_numpy(), "d": j.d.to_numpy(), "code": j.tz.astype(str).to_numpy(), "arrow": arrow,
                         "n_up": nu_, "n_dn": nd_})
