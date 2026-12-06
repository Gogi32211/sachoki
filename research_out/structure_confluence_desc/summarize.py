"""Summary of events.parquet (desc.py, STRUCT v2 causal) → RESULT.md + RESULT.json. DESCRIPTIVE ONLY — 2021-26 = the
detectors' own era. v1 (hindsight tab exits, returns void) is kept as RESULT_v1_hindsight.md / .json."""
import os, json
import numpy as np, pandas as pd
import sys, logging
H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(H, "..", "..", "backend"))
logging.disable(logging.WARNING)
from ai_journal.spike_zones import _load
E0 = pd.read_parquet(os.path.join(H, "events.parquet"))          # every event (liquid or not) — for the chance baseline
D = E0[E0.liq].copy()
D["year"] = D.date.str[:4]
out, md = {}, []
W = 10
WS = (0, 3, 5, 10, 20)
BANDS = ["<21", "21-89", "≥89"]

# chance baseline: on a random bar (after a 60-bar warm-up) of the SAME tickers, weighted by how many target events each
# ticker has, how often did a same-direction `prior` break fall within w bars before (incl. the bar)?
_G = _load("1d", None, 1400)[["ticker", "date"]]
_G["date"] = _G["date"].astype(str).str[:10]
NBAR = _G.groupby("ticker").size().to_dict()
POS = {tk: {d: i for i, d in enumerate(sorted(g.date))} for tk, g in _G.groupby("ticker")}
del _G


def chance(prior, target, dr):
    tgt = D[(D.kind == target) & (D.dir == dr)].ticker.value_counts()
    pr = E0[(E0.kind == prior) & (E0.dir == dr)].groupby("ticker").date.apply(list).to_dict()
    num = {w: 0.0 for w in WS}; den = 0
    for tk, cnt in tgt.items():
        n = NBAR.get(tk, 0)
        if n <= 80:
            continue
        a = np.zeros(n); a[[POS[tk][x] for x in pr.get(tk, []) if x in POS[tk]]] = 1
        cs = np.concatenate([[0.0], np.cumsum(a)])
        idx = np.arange(60, n)
        for w in WS:
            num[w] += cnt * ((cs[idx + 1] - cs[np.maximum(idx - w, 0)]) > 0).mean()
        den += cnt
    return {w: round(num[w] / den * 100, 1) if den else None for w in WS}


def stats(x):
    f = x.dropna(subset=["fwd"])
    if len(f) == 0:
        return {"n": int(len(x))}
    return {"n": int(len(x)), "n_fwd": int(len(f)), "days": int(f.date.nunique()), "tickers": int(f.ticker.nunique()),
            "raw_mean": round(f.fwd.mean(), 2), "raw_med": round(f.fwd.median(), 2), "win": round((f.fwd > 0).mean() * 100, 1),
            "xs_mean": round(f["xs"].mean(), 2), "xs_med": round(f["xs"].median(), 2),
            # day-clustered: mean of daily means (one vote per day)
            "xs_daymean": round(f.groupby("date")["xs"].mean().mean(), 2)}


def row(name, s):
    if "n_fwd" not in s:
        return f"| {name} | {s['n']} | – | – | – | – | – | – |"
    return (f"| {name} | {s['n']:,} | {s['days']:,} | {s['raw_mean']:+.2f} / {s['raw_med']:+.2f} | {s['win']:.0f} % | "
            f"{s['xs_mean']:+.2f} / {s['xs_med']:+.2f} | {s['xs_daymean']:+.2f} |")


def contrast(A, B):
    """with (A) minus without (B) on 20-d excess: raw, ATR-matched (same-day ATR% quintile, weighted by A), per price band."""
    A, B = A.dropna(subset=["xs"]), B.dropna(subset=["xs"])
    if len(A) == 0 or len(B) == 0:
        return {"n_with": int(len(A)), "n_without": int(len(B))}
    r = {"n_with": int(len(A)), "n_without": int(len(B)), "raw": round(A["xs"].mean() - B["xs"].mean(), 2),
         "median": round(A["xs"].median() - B["xs"].median(), 2)}
    num = den = 0.0
    for q in range(5):
        a, b = A[A.atrq == q], B[B.atrq == q]
        if len(a) >= 10 and len(b) >= 10:
            num += len(a) * (a["xs"].mean() - b["xs"].mean()); den += len(a)
    r["atr_matched"] = round(num / den, 2) if den else None
    r["bands"] = {}
    for bd in BANDS:
        a, b = A[A.band == bd], B[B.band == bd]
        r["bands"][bd] = [int(len(a)), round(a["xs"].mean() - b["xs"].mean(), 2) if len(a) >= 20 and len(b) >= 20 else None]
    yrs = {}
    for y in sorted(set(A.year) | set(B.year)):
        a, b = A[A.year == y], B[B.year == y]
        yrs[y] = [int(len(a)), round(a["xs"].mean(), 2) if len(a) else None, int(len(b)), round(b["xs"].mean(), 2) if len(b) else None]
    r["years"] = yrs
    r["years_pos"] = sum(1 for v in yrs.values() if v[1] is not None and v[3] is not None and v[1] > v[3])
    r["years_n"] = sum(1 for v in yrs.values() if v[1] is not None and v[3] is not None)
    return r


def fmt(v):
    return "–" if v is None else f"{v:+.2f}"


HDR = "| group | events | days | raw 20 d mean / median % | win | excess vs same-day market mean / median | excess, day-clustered |\n|---|---|---|---|---|---|---|"
CHDR = ("| contrast (box exits) | n with / without | Δ excess mean | Δ median | Δ ATR-matched | Δ <21 | Δ 21-89 | Δ ≥89 | years with > without |\n"
        "|---|---|---|---|---|---|---|---|---|")

for dr in ("up", "down"):
    B = D[(D.kind == "box") & (D.dir == dr)]
    T = D[(D.kind == "tri") & (D.dir == dr)]
    L = D[(D.kind == "tl") & (D.dir == dr)]
    sym = "╲" if dr == "up" else "╱"
    r = {"box_n": int(len(B)), "tri_n": int(len(T)), "tl_n": int(len(L))}
    for w in (0, 3, 5, 10, 20):
        r[f"box_with_tl_{w}"] = round((B.lag_tl.notna() & (B.lag_tl <= w)).mean() * 100, 1)
        r[f"box_with_tri_{w}"] = round((B.lag_tri.notna() & (B.lag_tri <= w)).mean() * 100, 1)
        r[f"tri_with_tl_{w}"] = round((T.lag_tl.notna() & (T.lag_tl <= w)).mean() * 100, 1)
        r[f"tri_with_box_{w}"] = round((T.lag_box.notna() & (T.lag_box <= w)).mean() * 100, 1)
    r["chance"] = {"tl_before_box": chance("tl", "box", dr), "tri_before_box": chance("tri", "box", dr),
                   "tl_before_tri": chance("tl", "tri", dr), "box_before_tri": chance("box", "tri", dr)}
    lag = B.lag_tl.dropna()
    r["lag_tl_quartiles"] = [float(q) for q in lag.quantile([0.25, 0.5, 0.75])] if len(lag) else None
    r["lag_tl_hist"] = {int(k): int(v) for k, v in lag.value_counts().sort_index().items()}
    r["tl_followed_by_box_10"] = round(L.box_after.notna().mean() * 100, 2)
    has_tl = B.lag_tl.notna() & (B.lag_tl <= W)
    has_tri = B.lag_tri.notna() & (B.lag_tri <= W)
    groups = {"▭ alone": B[~has_tl & ~has_tri], f"▭ + {sym}": B[has_tl & ~has_tri], "▭ + △": B[~has_tl & has_tri],
              f"▭ + △ + {sym}": B[has_tl & has_tri], "▭ all box exits": B, f"{sym} every line break": L,
              "△ all triangle breaks": T}
    r["groups_w10"] = {k: stats(v) for k, v in groups.items()}
    Bt = B[B.top500]
    ht5 = Bt.lag_tl.notna() & (Bt.lag_tl <= W)
    r["groups_w10_top500"] = {"▭ all box exits": stats(Bt), f"▭ + {sym}": stats(Bt[ht5]), f"▭ without {sym}": stats(Bt[~ht5]),
                              f"{sym} every line break": stats(L[L.top500]), "△ all triangle breaks": stats(T[T.top500])}
    r["contrast_tl"] = contrast(B[has_tl], B[~has_tl])
    r["contrast_tri"] = contrast(B[has_tri], B[~has_tri])
    r["contrast_tl_top500"] = contrast(Bt[ht5], Bt[~ht5])
    out[dr] = r

    md.append(f"\n## {'⬆ up' if dr == 'up' else '⬇ down'} breaks\n")
    md.append(f"Box exits {r['box_n']:,} · triangle breaks {r['tri_n']:,} · {sym} line breaks {r['tl_n']:,}.\n")
    md.append("| a same-direction … broke within N bars before (incl. the same bar) | 0 | 3 | 5 | 10 | 20 |\n|---|---|---|---|---|---|")
    for lab, key, ck in ((f"{sym} line before a box exit", "box_with_tl", "tl_before_box"),
                         ("△ triangle before a box exit", "box_with_tri", "tri_before_box"),
                         (f"{sym} line before a triangle break", "tri_with_tl", "tl_before_tri"),
                         ("▭ box exit before a triangle break", "tri_with_box", "box_before_tri")):
        md.append(f"| {lab} | " + " | ".join(f"**{r[f'{key}_{w}']:.0f} %**" for w in WS) + " |")
        md.append(f"| ⋯ chance: random bar of the same tickers | " + " | ".join(f"{r['chance'][ck][w]:.0f} %" for w in WS) + " |")
    if r["lag_tl_quartiles"]:
        q = r["lag_tl_quartiles"]
        md.append(f"\nBars from the {sym} break to the box exit (when within 20): quartiles {q[0]:.0f} / **{q[1]:.0f}** / {q[2]:.0f}.")
    md.append(f"The other way: only **{r['tl_followed_by_box_10']:.1f} %** of {sym} line breaks are followed by a box exit within 10 bars.\n")
    md.append(f"Next 20 bars after the break bar (entry next open), window {W}, all liquid events:\n")
    md.append(HDR)
    for k, s in r["groups_w10"].items():
        md.append(row(k, s))
    md.append(f"\nSame, point-in-time top-500 $vol names only:\n")
    md.append(HDR)
    for k, s in r["groups_w10_top500"].items():
        md.append(row(k, s))
    md.append(f"\nDoes the companion break change the box exit's next 20 days? (Δ = with − without, excess %; ATR-matched = inside "
              f"the same-day ATR% quintile)\n")
    md.append(CHDR)
    for name, c in ((f"{sym} within {W} bars", r["contrast_tl"]), (f"△ within {W} bars", r["contrast_tri"]),
                    (f"{sym} within {W} bars, top-500", r["contrast_tl_top500"])):
        if "raw" not in c:
            md.append(f"| {name} | {c['n_with']} / {c['n_without']} | – | – | – | – | – | – | – |"); continue
        bd = c["bands"]
        md.append(f"| {name} | {c['n_with']:,} / {c['n_without']:,} | {c['raw']:+.2f} | {c['median']:+.2f} | {fmt(c['atr_matched'])} | "
                  f"{fmt(bd['<21'][1])} | {fmt(bd['21-89'][1])} | {fmt(bd['≥89'][1])} | {c['years_pos']}/{c['years_n']} |")
    md.append(f"\nBy year, box exits with vs without the {sym} line (excess mean, n):\n")
    md.append(f"| year | with {sym} | without |\n|---|---|---|")
    for y, v in r["contrast_tl"].get("years", {}).items():
        md.append(f"| {y} | {fmt(v[1])} ({v[0]}) | {fmt(v[3])} ({v[2]}) |")

head = ("# STRUCTURE_CONFLUENCE_DESC v2 — descriptive count, NOT a verdict\n\n"
        "Studio 1D bars 2021-05 → 2026-12, tickers with median $vol ≥ $5M, events only when close ≥ $5 and $vol ≥ $5M on the bar. "
        "Detectors = the causal STRUCT v2 the Superchart 🧩 layer and the TradingView twin draw (ai_journal/structure.py: "
        "box_causal, tri_causal at 8 touches, LuxAlgo-style ╲ lines; box exits have a 20-bar same-direction cooldown). "
        "Every break is the one visible on that day — failed breakouts included. These years are the detectors' own era "
        "(in-sample), outcomes are fixed 20-bar returns from the next open, nothing was sealed — any difference below is a lead "
        "for a sealed 20-year test, not an edge.\n\n"
        "v1 of this count (RESULT_v1_hindsight.md) used the Bases / Triangles tabs' hindsight-selected exits; its return "
        "columns (+7.4 % after an up box exit) were an artefact and are superseded by this file.\n")
open(os.path.join(H, "RESULT.md"), "w").write(head + "\n".join(md) + "\n")
json.dump(out, open(os.path.join(H, "RESULT.json"), "w"), indent=1, default=str)
print(head + "\n".join(md))
