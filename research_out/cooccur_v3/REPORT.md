# COOCCUR_V3 — every Superchart row on one bar (2026-11-02, descriptive, no k)

**Inputs**
- Bars: 3,051,618 liquid prod bars, 2021-07..2026-10.
- Marks: 1,332 in total.
  - 277 engine marks (COOCCUR_V2).
  - 594 V4 catalogue keys from `data/v4_signals.parquet`: VOL7, ⚛️, PV, ECHO, UDN★, SHAPE, L-VX, OVD, ▽△, EDGE, SEQ/ENS, MTF, W2 …
  - Extra rows: U/DN, P/D, 🎨15m, 🔄%/🔄+%, ⚖️, 📶/📶W, CONF, GOG, CTX, RITA, E1.

**Not included (live-only, no per-bar history):** ⛰, 🏅, 🔄W/🔄+W, ⚖️W, VRP ⚖️25, and the exact SEQ/ENS up% (direction is included).

**Method**
- Same estimand as V2: adjusted lift over strata day × price band × ATR quintile.
- Minimum co-occurrence > 20.
- Stability is checked on the halves 2021-23 / 2024-26 and on the three price bands.
- `report.py` folds aliases (Jaccard ≥ 0.98): 92 groups, 99 marks. It also maps V4 bare keys to their engine rows.

**Findings**
- **Most independent rows** (share of their signal pairs with lift ≥ 2):

  | Row | Share |
  |---|---|
  | UDN★ | 0.1 % |
  | ⚖️ | 3.2 % |
  | SEQ/ENS | 3.8 % |
  | SFX, body·wick | ~3–4 % |
  | 📶W | 6 % |
  | MTF | 7 % |
  | ▽△ | 7 % |
  | ⚛️ | 7 % |
  | 🔄% | 8 % |
  | OVD | 8 % |
  | VOL7 | 9 % |
  | 🎨 | 9 % |

- **Most entangled rows:** 📈E1 42 %, profile 39 %, VOL× 37 %, CISD 26 %, L34 grade 26 %, FRI 25 %.
- **The earnings day is a hub.** E1 co-occurs with W2 SOS ×55, ROCKET ×43, VOL7 VB2 ×30, RITA BRK ×25, ECHO BOV ×11, OVD rc30 ×9 and PV UPR ×9.
- **Row pairs at 100 % lift ≥ 2:** L↔L34 grade, FLY↔G, FRI↔L-VX, VABS↔VOL×.
  - P↔U/DN: median ×11 (U5+P50 ×18.6, n 13.7 k).
  - D↔U/DN: median ×7.
- **Cross-row aliases (18):**
  - ⚛️ U ≡ close > EMA20, ⚛️ D ≡ close < EMA20
  - HILO↑ ≡ R2X
  - SVS appears in COMBO, CTX and the engine
  - F6 ≡ T6
  - GOG G1P ≡ GOG+
  - lead-in-lag ≡ EDGE lead
- **UTAD** co-occurs with 📶 KRB↓ ×62, OB↓q5 ×47 and ⚛️ _ph_utad ×27: the same top-rejection bar shown in four rows.

**Page:** https://claude.ai/artifact/Am7NMfKCvxQogmYTdPRWEr (version 2). `data/` is regenerable and not committed.
