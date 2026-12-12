"""TL_RETEST_V1 — example charts (descriptive) from RESULT.json['examples'] → examples_good.png / examples_bad.png.
usage (repo root): backend/.venv/bin/python research_out/tl_retest_v1/charts.py"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, pyarrow.parquet as pq  # noqa: E401
import matplotlib; matplotlib.use("Agg")  # noqa: E702
import matplotlib.pyplot as plt  # noqa: E402

STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
R = json.load(open(f"{H}/RESULT.json")); EX = R["examples"]
tks = sorted({e["ticker"] for e in EX})
B = pq.read_table(STITCHED, columns=["ticker", "d", "open", "high", "low", "close", "volume"], filters=[("ticker", "in", tks)]).to_pandas()
BG, FG, MUT = "#0b1220", "#d7dee8", "#7c8796"
UP, DN, LINE, MARK = "#5fb88a", "#d0645c", "#e0a458", "#8fb3e0"


def draw(ax, e):
    S = B[B.ticker == e["ticker"]].sort_values("d").reset_index(drop=True)
    ib = int(S.index[S.d == e["d_b"]][0]); ir = int(S.index[S.d == e["d_r"]][0]); ip = int(S.index[S.d == e["piv_d"]][0])
    a, z = max(0, ip - 10), min(len(S), ir + 62)
    X = S.iloc[a:z].reset_index(drop=True); off = a
    for i, r in X.iterrows():
        col = UP if r.close >= r.open else DN
        ax.vlines(i, r.low, r.high, color=col, lw=0.7)
        ax.add_patch(plt.Rectangle((i - 0.3, min(r.open, r.close)), 0.6, max(abs(r.close - r.open), 1e-9), color=col, lw=0))
    xs = np.arange(ip - off, min(ir + 25, z) - off)
    ax.plot(xs, e["line_v"] - e["line_s"] * (xs + off - ip), color=LINE, lw=1.2, ls="-")
    ax.axvline(ib - off, color=MARK, lw=0.8, ls=":"); ax.axvline(ir - off, color=FG, lw=0.8, ls="--")
    if ir + 1 < len(S):
        ax.scatter([ir + 1 - off], [S.open.iat[ir + 1]], color=FG, s=18, zorder=5)
    ax.set_title(f"{e['ticker']} · break {e['d_b']} · retest {e['d_r']}\nraw {e['raw']:+.1f} %  ·  vs market {e['M2']:+.1f} pp" + ("  · combo ✓" if e.get("combo") else ""),
                 color=FG, fontsize=9)
    ax.set_facecolor(BG); ax.tick_params(colors=MUT, labelsize=7); [s.set_color(MUT) for s in ax.spines.values()]
    ax.set_xticks([])


for kind in ("good", "bad"):
    ex = [e for e in EX if e["kind"] == kind]
    if not ex:
        continue
    fig, axs = plt.subplots(2, 3, figsize=(15, 8.5), facecolor=BG)
    for ax, e in zip(axs.ravel(), ex):
        draw(ax, e)
    for ax in axs.ravel()[len(ex):]:
        ax.axis("off")
    lab = "GOOD — top third vs market" if kind == "good" else "BAD — bottom third vs market"
    fig.suptitle(f"TL_RETEST_V1 · HOLDOUT 2022-26 · {lab}\norange = ╲ line (extended) · dotted = break · dashed = retest bar · dot = entry (next open)",
                 color=FG, fontsize=11)
    fig.tight_layout(rect=(0, 0, 1, 0.93)); fig.savefig(f"{H}/examples_{kind}.png", dpi=110, facecolor=BG); plt.close(fig)
    print("saved", f"examples_{kind}.png")
