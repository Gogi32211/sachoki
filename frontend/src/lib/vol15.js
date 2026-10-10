// 💥15m zones — ONE definition for the Superchart cell, its CSV, and the Ultra filters (2026-10-10).
//
// O = first 15m bar ÷ middle-bar mean · C = last 15m bar ÷ middle-bar mean · M = biggest middle bar ÷ mean
// (backend rounds each to 0.1). Δ = M − C and ΔO = O − M are taken from those rounded values, so a
// 2.9 − 3.1 floating-point remainder can never push a cell out of its zone.
//
//   'b' 🟦 O ≥ 4.5, M ≥ 3, C < 4 — heavy open + intraday event + not-heavy close: 3-bar pivot ~33 % vs
//          ~20 % (×1.39 location-controlled, weakest year ×1.31; OCM_PIVOT_V1 + band follow-up, thresholds
//          chosen on the same data). Descriptive, no direction. Takes precedence.
//   'o' 🟧 |Δ| ≤ 0.3 and |ΔO| ≤ 0.3 (user display zone)
//   'f' 🟪 |Δ| ≤ 0.3 (user display zone; |Δ| small ≈ turn zone, VOL15_SPLIT_V1)
const r1 = x => Math.round(x * 10) / 10

export function vol15(o, c, m) {
  if (c == null) return { dl: null, dlo: null, zone: null }
  const dl = m != null ? r1(m - c) : null
  const dlo = m != null && o != null ? r1(o - m) : null
  const inD = dl != null && dl >= -0.3 && dl <= 0.3
  const inDO = dlo != null && dlo >= -0.3 && dlo <= 0.3
  const blue = o != null && m != null && o >= 4.5 && m >= 3 && c < 4
  const zone = blue ? 'b' : inD && inDO ? 'o' : inD ? 'f' : null
  return { dl, dlo, zone }
}

export const vol15Row = b => vol15(b?.vol_open_x, b?.vol_close_x, b?.vol_mid_x)

export const VOL15_ZONE_NAME = { b: 'BLUE', o: 'ORANGE', f: 'FUCHSIA' }
