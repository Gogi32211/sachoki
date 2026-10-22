# PHYS_VOL_V1 — physics together with VOL7 + UDN★V + L-VX + OVD

Sealed 2026-10-23, seal `a50e964d7a220733`, k = 2. It uses the same bars, label, windows and model settings as PHYS_WHOLE_V1. Code, spec and `out.txt` are in `research_out/phys_vol_v1/`.

**Coverage** (MINE / VERIFY):

| layer | MINE | VERIFY |
|---|---:|---:|
| VOL7 | 99.6 % | 99.2 % |
| UDN★V | 95 % | 97 % |
| L-VX | 33 % | 33 % |
| OVD | 39 % | 39 % |

L-VX and OVD exist only on bars where those layers fire.

## Part 1 — map (descriptive)

**Physics and the volume layers are nearly independent.** Every Spearman |ρ| ≤ 0.15. The largest are:

| pair | ρ |
|---|---:|
| K (Hooke) ↔ UDN nv_pos−nv_neg | +0.150 |
| R (resistance) ↔ VOL7 ratio | +0.145 |
| K ↔ L-VX tier | −0.112 |
| K ↔ OVD rv_c60 | −0.106 |

E and M barely touch VOL7 (E ↔ ratio 0.08). Physics measures price shape and energy; the volume layers measure participation. They are different information.

**Divergence cells.** Adjusted book-exit pp, MINE / VERIFY:

| cell | MINE | VERIFY |
|---|---:|---:|
| ABSORPTION: small move (< 0.5 ATR) on high VOL7 (mr ≥ 4) | −0.13 | **−0.83** |
| EMPTY MOVE: > 1 ATR on low VOL7 (mr ≤ 1) | −0.40 | −0.56 |
| **E-top & ABSORPTION** | **−0.51** | **−1.83** |
| E-top, no absorption | −0.33 | −0.12 |
| **M-top & ABSORPTION** | −0.26 | **−1.45** |
| M-top & EMPTY MOVE | −2.10 | −0.87 |

**Absorption read universe-wide is NEGATIVE.** It is worst when physics shows peak energy or momentum: heavy volume that does not move a stretched price is churning or distribution, not accumulation. This does not contradict the book's "absorbed effort = buy" law, which holds AT bottoms (Z-absorption, red L34, ▽△). Location decides which way absorption reads.

## Part 2 — sealed tests: 0 / 2 (by the registered +1 pp rule)

| test | spread PHYS+VOL | spread PHYS | Δ (CI) | years 24 / 25 / 26 | verdict |
|---|---:|---:|---|---|---|
| A all bars | **+2.29** | +1.59 | **+0.69 [+0.52, +0.89]** | +0.80 / +1.06 / −0.05 | NULL (< +1 pp) |
| B 💪🏆 bottoms | +0.78 | +0.87 | −0.09 [−0.59, +0.47] | −0.07 / −0.47 / +0.38 | NULL |

- **On all bars the volume layers add real but sub-threshold information.** Physics plus volume together give a spread of +2.29 against +1.17 for ATR/price/RSI alone, about +1.1 pp in total. In 2026 the gain is ~0. The model's volume features are UDN nv_l34 (4 %), VOL7 prior_move (3 %) and UDN nv_neg_c (2 %); L-VX and OVD contribute little.
- **On 💪🏆 bottoms the volume layers add nothing.** The bottom with RS already contains what they say.

## Expectation check

| expectation | result |
|---|---|
| E/M moderately tied to VOL7 | ✘ — near-independent (ρ ≤ 0.08) |
| A +0.2..+0.5, NULL | ✔ NULL (+0.69, slightly above the band) |
| B more on bottoms | ✘ (−0.09) |

## Consequence

- **No build.** Physics and volume are independent descriptions.
- **Combined they rank bars a little** (+1.1 pp over price/ATR/RSI), but below the bar, and not in 2026.
- **The useful, consistent fact is the divergence cell.** Peak-energy / peak-momentum bars with absorption (high volume, no move) are clearly negative: −1.8 / −1.5 VERIFY and negative in MINE. As a VETO hypothesis away from bottoms, it would need its own sealed test.
