// 💥15m zones — ONE definition for the Superchart cell, its CSV, and the Ultra filters (2026-10-10).
//
// O = first 15m bar ÷ middle-bar mean · C = last 15m bar ÷ middle-bar mean · M = biggest middle bar ÷ mean
// (backend rounds each to 0.1). Δ = M − C and ΔO = O − M are taken from those rounded values, so a
// 2.9 − 3.1 floating-point remainder can never push a cell out of its zone.
//
//   'b' 🟦 O ≥ 4.5, M ≥ 3, C < 0.8 × the ticker's own closing norm (median C of its previous 60 15m
//          sessions; REL_OCM_V1 2026-10-11: relative C ranks pivots better than absolute, 5/5 yrs) —
//          heavy open + intraday event + a close lighter than usual for THIS stock: pivot lift ×1.47
//          (weakest year ×1.42). Without a norm (< 40 sessions of 15m history) it falls back to C < 4
//          (the earlier absolute rule, ×1.40). Thresholds chosen on the same data — descriptive, no direction.
//   15m display V4 (ZONE_V4, user 2026-10-12; VERIFY 2024-26 turn lift vs location in brackets, k=10):
//   'b' 🟦 ×1.45 · 'r' 🩵 ×1.28 · 'f' 🟪 Δ ≥ 0 & C < 0.8× own norm, outside 🟨 ×1.17 (backgrounds); 🟨 |Δ|,|ΔO| ≤ 0.8 ×1.06 is shown
//   only in the 🟨 / 🎨 rows (vol15Flags), not as a background.
//   🟧 / 🟩 backgrounds were removed on 15m (🟧 Δ ≤ −2 is the ordinary day, 69 %, ×0.955). No colour has a return
//   edge. The 🔄 TURN% model keeps its V3 zones (a V4 refit was weaker), so display ≠ model zones on purpose.
//   30m / 1H keep the old 🟦 / 🟧 (both small) / 🟪 (|Δ| small) logic.
const r1 = x => Math.round(x * 10) / 10
const r2 = x => Math.round(x * 100) / 100

// 💥30m / 💥1H (user 2026-10-11): the same cell built from the same 15m bars grouped into 30 / 60-minute blocks
// (backend main.api_bar_signals, 2 decimals). Coarser blocks compress every ratio, so each threshold is
// FREQUENCY-MATCHED to 15m on 2021-08..2023-12 (every 15m ticker-day): the 30m/1H value that fires as often
// as the 15m one. Resulting zone shares 🟦 1.6/1.8/1.6 % · 🟧 0.7/0.6/0.8 % · 🟪 5.3/5.4/5.9 % (15m/30m/1H).
// The relative-C rules (C < 0.8× / > 1.3× own norm) are scale-free and stay as they are.
// Display only: nothing about 30m/1H has been tested against turns or returns.
export const VOL_TH = {
  '15m': { O_blue: 4.5, M_blue: 3.0, C_blue_fallback: 4.0, dl_zone: 0.3, dlo_zone: 0.3,
           O_lime: 3.0, M_sky: 3.3, C_amber_fallback: 5.0, dl_hot: 2.0, dl_near: 0.5, dp: 1 },
  '30m': { O_blue: 3.81, M_blue: 2.07, C_blue_fallback: 2.99, dl_zone: 0.25, dlo_zone: 0.2,
           O_lime: 2.62, M_sky: 2.25, C_amber_fallback: 3.6, dl_hot: 1.08, dl_near: 0.39, dp: 2 },
  '1h':  { O_blue: 3.29, M_blue: 1.55, C_blue_fallback: 1.57, dl_zone: 0.09, dlo_zone: 0.13,
           O_lime: 2.35, M_sky: 1.64, C_amber_fallback: 1.88, dl_hot: 0.95, dl_near: 0.14, dp: 2 },
}

// 'r' 🩵 relative blue (user 2026-10-12, display only, untested): O and M at/above the ticker's OWN 70th percentile of
//        its previous 120 sessions (backend vol_open_qrel / vol_mid_qrel) AND C < 0.8× its own norm. 🟦 keeps priority.
export function vol15(o, c, m, crel, tf = '15m', oq = null, mq = null) {
  if (c == null) return { dl: null, dlo: null, zone: null }
  const T = VOL_TH[tf], rr = T.dp === 1 ? r1 : r2
  const dl = m != null ? rr(m - c) : null
  const dlo = m != null && o != null ? rr(o - m) : null
  // 15m: |Δ| < 0.3 — 0.3 itself belongs to 🟩 (user 2026-10-12, ZONE_BOUNDARY_V2). The 🔄 TURN% model was
  // refitted on the same strict zones (TURN_PCT_V2), so display and model agree. 30m / 1H keep their ≤.
  const strict = tf === '15m'
  const inD = dl != null && (strict ? Math.abs(dl) < T.dl_zone : Math.abs(dl) <= T.dl_zone)
  const inDO = dlo != null && (strict ? Math.abs(dlo) < T.dlo_zone : Math.abs(dlo) <= T.dlo_zone)
  const lightClose = crel != null ? crel < 0.8 : c < T.C_blue_fallback
  const blue = o != null && m != null && o >= T.O_blue && m >= T.M_blue && lightClose
  const relBlue = tf === '15m' && o != null && m != null && oq != null && mq != null && crel != null
    && o >= oq && m >= mq && crel < 0.8
  if (tf === '15m') {
    const gold = dl != null && dlo != null && Math.abs(dl) <= 0.8 && Math.abs(dlo) <= 0.8
    // PURPLE_V5 (2026-10-12): Δ ≥ 0 AND a close lighter than the ticker's own norm, outside 🟨. VERIFY 2024-26 ×1.17
    // (CI 1.14..1.21, every year, $21-89), no flooding. Plain Δ ≥ 0 flooded thin names (149 tickers > 50 % of days).
    const purple = dl != null && dl >= 0 && !gold && crel != null && crel < 0.8
    // 🟨 is NOT a background any more (user 2026-10-12: weakest colour ×1.06 and it floods evenly-traded names —
    // PLTR 27 % of days); it lives in the 🟨 row and the 🎨 row only
    return { dl, dlo, zone: blue ? 'b' : relBlue ? 'r' : purple ? 'f' : null }
  }
  const zone = blue ? 'b' : inD && inDO ? 'o' : inD ? 'f' : null
  return { dl, dlo, zone }
}

// Every 15m colour a bar satisfies, WITHOUT priority (user 2026-10-12: size 🟦/🩵 and shape 🟪/🟨 overlap).
// Same thresholds as vol15(); order 🟦 🩵 🟪 🟨.
export function vol15Flags(b) {
  const o = b?.vol_open_x, c = b?.vol_close_x, m = b?.vol_mid_x, crel = b?.vol_close_rel
  if (c == null || m == null || o == null) return null
  const T = VOL_TH['15m']
  const dl = r1(m - c), dlo = r1(o - m)
  const light = crel != null ? crel < 0.8 : c < T.C_blue_fallback
  return {
    b: o >= T.O_blue && m >= T.M_blue && light,
    r: b?.vol_open_qrel != null && b?.vol_mid_qrel != null && crel != null && o >= b.vol_open_qrel && m >= b.vol_mid_qrel && crel < 0.8,
    f: dl >= 0 && !(Math.abs(dl) <= 0.8 && Math.abs(dlo) <= 0.8) && crel != null && crel < 0.8,
    y: Math.abs(dl) <= 0.8 && Math.abs(dlo) <= 0.8,
  }
}

export const vol15Row = b => vol15(b?.vol_open_x, b?.vol_close_x, b?.vol_mid_x, b?.vol_close_rel, '15m', b?.vol_open_qrel, b?.vol_mid_qrel)

// the four numbers of one TF from a Superchart bar
export const VOL_TF_FIELDS = {
  '15m': b => [b?.vol_open_x, b?.vol_close_x, b?.vol_mid_x, b?.vol_close_rel],
  '30m': b => [b?.vol30_o, b?.vol30_c, b?.vol30_m, b?.vol30_crel],
  '1h':  b => [b?.vol60_o, b?.vol60_c, b?.vol60_m, b?.vol60_crel],
}
export const volTfRow = (b, tf) => { const [o, c, m, cr] = VOL_TF_FIELDS[tf](b); return { o, c, m, crel: cr, ...vol15(o, c, m, cr, tf) } }

export const VOL15_ZONE_NAME = { b: 'BLUE', r: 'CYAN', f: 'FUCHSIA', y: 'GOLD', o: 'ORANGE' }
