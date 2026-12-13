"""BIG_MOVE_ANATOMY_V1 charts: (1) the median picture −10 … +20 (price, volume, RSI) big moves vs look-alikes;
(2) 20 example big moves + 10 look-alikes (close, shaded 2-week pre-window). Reads RESULT.json, data/anchors.npz and the stitched frame
(row order = Book21: sorted by ticker, d)."""
import os, json
import numpy as np, pandas as pd  # noqa: E401
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

H = os.path.dirname(os.path.abspath(__file__))
BLUE, GRAY, TXT, TXT2, GRID = "#257de0", "#8c8c8c", "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({"font.size": 11, "axes.edgecolor": GRID, "axes.labelcolor": TXT2, "xtick.color": TXT2, "ytick.color": TXT2,
                     "axes.titlecolor": TXT, "axes.titlesize": 12, "axes.titleweight": "regular"})
R = json.load(open(f"{H}/RESULT.json")); P = R["picture"]; k = np.array(P["k"])

fig, axs = plt.subplots(3, 1, figsize=(9, 9), sharex=True)
for ax, key, lab in zip(axs, ["close_vs_t0_%", "vol_x", "rsi"], ["ფასი t0-თან, %", "მოცულობა × საშ. (t0−10)", "RSI"]):
    ax.axvspan(-9.5, 0.5, color="#f2f2f2", zorder=0)
    ax.axvline(0, color=TXT2, lw=1, ls=(0, (2, 2)))
    ax.plot(k, P["big"][key], color=BLUE, lw=2, label="დიდი ზრდა")
    ax.plot(k, P["lookalike"][key], color=GRAY, lw=2, label="მსგავსი, არ აფეთქდა")
    ax.set_ylabel(lab); ax.grid(axis="y", color=GRID, lw=0.8); ax.spines[["top", "right"]].set_visible(False)
    ax.text(k[-1] + 0.3, P["big"][key][-1], "დიდი ზრდა", color=TXT, va="center", fontsize=10)
    ax.text(k[-1] + 0.3, P["lookalike"][key][-1], "მსგავსი", color=TXT2, va="center", fontsize=10)
axs[0].legend(frameon=False, loc="upper left")
axs[0].set_title(f"დიდი ზრდის წინ და შემდეგ — მედიანა ({R['n_events']:,} შემთხვევა vs {R['n_controls']:,} მსგავსი)")
axs[-1].set_xlabel("დღე t0-დან (t0 = ზრდის დასაწყისი; ნაცრისფერი ზოლი = 2 კვირა მანამდე)")
fig.tight_layout(); fig.savefig(f"{H}/picture.png", dpi=130); plt.close(fig)

# examples
Z = np.load(f"{H}/data/anchors.npz"); A, isE = Z["A"], Z["isE"]
Bf = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet", columns=["ticker", "d", "close"])
Bf = Bf.sort_values(["ticker", "d"]).reset_index(drop=True)
c = Bf.close.to_numpy(float); T = Bf.ticker.to_numpy(); Dd = Bf.d.astype(str).to_numpy()
rng = np.random.default_rng(20261213)
ev = A[isE]; ct = A[~isE]
ok_e = ev[(c[ev] >= 21)]                                  # readable examples: price ≥ $21
pick_e, seen = [], set()
for i in rng.permutation(ok_e):
    if T[i] in seen: continue
    seen.add(T[i]); pick_e.append(i)
    if len(pick_e) == 20: break
ok_c = ct[c[ct] >= 21]
pick_c = list(rng.choice(ok_c, 10, replace=False))
fig, axs = plt.subplots(6, 5, figsize=(15, 15))
for ax, i, isb in zip(axs.flat, pick_e + pick_c, [True] * 20 + [False] * 10):
    w = np.arange(i - 30, i + 26); w = w[(w >= 0) & (w < len(c))]; w = w[T[w] == T[i]]
    y = c[w] / c[i] * 100 - 100
    ax.axvspan(-9.5, 0.5, color="#f2f2f2", zorder=0); ax.axvline(0, color=TXT2, lw=0.8, ls=(0, (2, 2)))
    ax.plot(w - i, y, color=BLUE if isb else GRAY, lw=1.6)
    g = (c[i + 1:i + 21].max() / c[i] - 1) * 100 if i + 21 <= len(c) else np.nan
    ax.set_title(f"{T[i]} {Dd[i]}  {'+' if g >= 0 else ''}{g:.0f}%", fontsize=9.5, color=TXT if isb else TXT2)
    ax.grid(axis="y", color=GRID, lw=0.6); ax.spines[["top", "right"]].set_visible(False); ax.tick_params(labelsize=8)
fig.suptitle("ზედა 4 რიგი: დიდი ზრდა (ლურჯი) · ქვედა 2 რიგი: მსგავსი, რომელიც არ აფეთქდა (ნაცრისფერი) · close % t0-თან, −30…+25 დღე",
             fontsize=12, color=TXT)
fig.tight_layout(rect=(0, 0, 1, 0.97)); fig.savefig(f"{H}/examples.png", dpi=110); plt.close(fig)
print("charts written")
