"""User Pine 261026_HJ_W2 ported: T/Z geometry (H/J) and the L volume family (W) against bar[k] instead of bar[1].
port(df, k) returns the H/J code and W digits; k = 1 must reproduce our DB t_sig/z_sig/l_sig (parity), k = 2 is the
user's H/J/W, k = 3 the proposed −3 variant. Outcome-free."""
import numpy as np, pandas as pd

BULL = ["H4", "H6", "H1G", "H2G", "H1", "H2", "H9", "H10", "H3", "H11", "H5", "H12"]
BEAR = ["J4", "J6", "J1G", "J2G", "J1", "J2", "J9", "J10", "J3", "J11", "J5", "J12", "J7"]


def _lag(x, k, same):
    y = np.r_[np.full(k, np.nan), x[:-k]]; y[~same] = np.nan; return y


def port(o, h, l, c, v, tk, k):
    n = len(o); same = np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
    o2, c2, h2, l2, v2 = (_lag(x, k, same) for x in (o, c, h, l, v))
    doji = c == o; isBull = c > o; isBear = c < o
    refBull = c2 > o2; refBear = (c2 < o2) | (c2 == o2)
    refTop = np.fmax(o2, c2); refBot = np.fmin(o2, c2); refBody = np.abs(c2 - o2)
    cTop = np.fmax(o, c); cBot = np.fmin(o, c); cBody = np.abs(c - o)
    eng = (cTop >= refTop) & (refBot >= cBot) & (cBody / np.fmax(refBody, 0.01) >= 1.0)
    ins = (cTop <= refTop) & (cBot >= refBot)
    with np.errstate(invalid="ignore"):
        H = {"H1G": refBear & (o > c2) & (o > o2) & (c > o2) & isBull, "H1": refBear & (o >= c2) & (o2 >= o) & (c > o2) & isBull,
             "H2G": refBull & (o >= o2) & (o > c2) & (c > c2) & isBull, "H2": refBull & (o >= o2) & (o <= c2) & (c > c2) & isBull,
             "H3": refBear & isBull & (o < o2) & (o < c2) & (c < o2) & (c > c2), "H4": refBear & isBull & eng,
             "H5": refBear & isBull & (o < o2) & (o < c2) & (c < o2) & (c2 >= c), "H6": refBull & isBull & eng,
             "H9": refBear & isBull & ins, "H10": refBull & isBull & ins, "H11": refBull & (o < o2) & ((c < c2) | (c < o2)) & isBull,
             "H12": refBull & isBull & (o < o2) & (c < o2)}
        J = {"J1G": refBull & (o < c2) & (o < o2) & (c < o2) & isBear, "J1": refBull & (o <= c2) & (o > o2) & (c < o2) & isBear,
             "J2G": refBear & (o <= o2) & (o < c2) & (c < c2) & isBear, "J2": refBear & (o <= o2) & (o >= c2) & (c < c2) & isBear,
             "J3": refBull & isBear & (o > o2) & (o > c2) & (c > o2) & (c < c2), "J4": refBull & isBear & eng,
             "J5": refBull & isBear & (o > o2) & (o > c2) & (c > o2) & (c >= c2), "J6": refBear & isBear & eng,
             "J9": refBull & isBear & ins, "J10": refBear & isBear & ins, "J11": refBear & (o > o2) & isBear & ((c > c2) | (c > o2)),
             "J12": refBull & (o <= o2) & (c < o)}
    anyb = np.any([H[x] for x in H], 0); anys = np.any([J[x] for x in J], 0); J["J7"] = doji & ~anyb & ~anys
    code = np.full(n, "", dtype=object)
    for nm in reversed(BEAR):
        code = np.where(J[nm], nm, code)
    bcode = np.full(n, "", dtype=object)
    for nm in reversed(BULL):
        bcode = np.where(H[nm], nm, bcode)
    code = np.where(bcode != "", bcode, code); code = np.where(same, code, "")
    # W (old L) vs bar[k]: Bollinger(volume, 20, 1) buckets of the current bar, compared with the bucket k bars back
    s = pd.Series(v); g = s.groupby(tk)
    mid = g.transform(lambda x: x.rolling(20).mean()).to_numpy(); sd = g.transform(lambda x: x.rolling(20).std(ddof=0)).to_numpy()
    up, lo = mid + sd, mid - sd
    b = np.where(v < lo, 0, np.where(v < mid, 1, np.where(v < up, 2, np.where(v < up + mid, 3, 4)))).astype(float)
    b[~np.isfinite(mid)] = np.nan; b2 = _lag(b, k, same)
    sameB = b == b2; vUp = v > np.nan_to_num(v2); vDn = v < np.nan_to_num(v2)
    bDown = b2 > b; bUp = b2 < b
    vDA = bDown | (sameB & vDn); vUA = bUp | (sameB & vUp)
    upC, dnC = c > c2, c < c2; noNL = c >= l2; noNH = c <= h2
    W = [vDA & upC, vDA & noNL, vUA & upC, vUA & noNH, vDA & dnC, vUA & dnC]
    wd = np.full(n, "", dtype=object)
    for i, m in enumerate(W, 1):
        wd = np.where(m & np.isfinite(b2), wd + str(i), wd)
    return code, np.where(wd != "", "L" + wd, "")
