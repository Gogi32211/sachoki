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
//   'o' 🟧 |Δ| ≤ 0.3 and |ΔO| ≤ 0.3 (user display zone)
//   'f' 🟪 |Δ| ≤ 0.3 (user display zone; |Δ| small ≈ turn zone, VOL15_SPLIT_V1)
const r1 = x => Math.round(x * 10) / 10

export function vol15(o, c, m, crel) {
  if (c == null) return { dl: null, dlo: null, zone: null }
  const dl = m != null ? r1(m - c) : null
  const dlo = m != null && o != null ? r1(o - m) : null
  const inD = dl != null && dl >= -0.3 && dl <= 0.3
  const inDO = dlo != null && dlo >= -0.3 && dlo <= 0.3
  const lightClose = crel != null ? crel < 0.8 : c < 4
  const blue = o != null && m != null && o >= 4.5 && m >= 3 && lightClose
  const zone = blue ? 'b' : inD && inDO ? 'o' : inD ? 'f' : null
  return { dl, dlo, zone }
}

export const vol15Row = b => vol15(b?.vol_open_x, b?.vol_close_x, b?.vol_mid_x, b?.vol_close_rel)

export const VOL15_ZONE_NAME = { b: 'BLUE', o: 'ORANGE', f: 'FUCHSIA' }
