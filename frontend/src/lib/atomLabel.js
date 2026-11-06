// 🔬 lake atom name → how the Superchart shows it: { row, label, cls, full, raw }
// v4:<key> / sig_<key> → the V4 catalogue (SIG_GROUPS + V4_EXTRA_GROUPS: label + colour); T|ROW|token → row ROW, chip token;
// <family>:<token> (EDGEP:HB15, combo_sig:CONSO, PHYS:S3U, U/DN:U4 …) → row family, chip token.
// Row of a V4 key = the same prefix rules COOCCUR_V3 used (research_out/cooccur_v3/run.py V4_FAM).
import { useEffect, useState } from 'react'

const V4_ROW = [[/^(x_vol7|vol7)/, 'VOL7'], [/^(_ph|x_phys)/, '⚛️'], [/^pv/, 'PV'], [/^(shape|x_shape)/, 'SHAPE'], [/^ve/, 'ECHO'],
  [/^lbal/, 'UDN★'], [/^ovdmap/, 'OVD'], [/^lvx/, 'L-VX'], [/^(x_edge|uf_edge|x_edges)/, 'EDGE'], [/^(seq|x_seq)/, 'SEQ/ENS'],
  [/^gog/, 'GOG'], [/^(w2|wt)/, 'W2'], [/^d_/, 'D'], [/^(x_mtf|x_h1|x_h4|x_rev)/, 'MTF'], [/^x_turn/, 'TURN'], [/^x_anat/, '▽△'],
  [/^tz/, 'TZ'], [/^_l5/, 'L5'], [/^(_bw|x_bw)/, 'BW'], [/^_gr/, 'GR'], [/^(_wl|_l\b)/, 'L'], [/^_vb/, 'VOL B'],
  [/^(_ne|_wk|_pen|_cl)/, 'suffix'], [/^uf_comp/, 'COMPOSITE'], [/^(_gt|_lt|_cross|_not)/, 'EMA'], [/^(_rsi|_ci)/, 'OSC'],
  [/^lead/, 'LEAD'], [/^x_l34/, 'L34'], [/^(fly|x_fly)/, 'FLY'], [/^x_profile/, 'PROFILE'], [/^para/, 'PARA'], [/^x_whisper/, 'WHISPER']]
const FAM_ROW = { EDGEP: 'EDGE', EDGE: 'EDGE (20 წ.)', combo_sig: 'COMBO', ne_suffix: 'suffix', wick_suffix: 'suffix', close_suffix: 'suffix',
  penetration_suffix: 'suffix', vol_bucket: 'VOL', PHYS: '⚛️', bar_line5: 'L-line', l_sig: 'L', ult_sig: 'ULTRA', bar_body_wick: 'BW',
  bar_gap_range: 'GAP', rsi2_state: 'RSI2', wyc_phase: 'Wyckoff' }

let CAT = null, LOADING = null
function loadCatalogue() {
  if (CAT || LOADING) return LOADING
  LOADING = import('../components/UltraScanPanel').then(m => {
    CAT = {}; for (const g of [...m.SIG_GROUPS, ...m.V4_ALL_GROUPS]) if (g?.key && !CAT[g.key]) CAT[g.key] = g
    return CAT
  }).catch(() => { CAT = {}; return CAT })
  return LOADING
}

const short = l => {
  let s = String(l).split(' (')[0].split(' [')[0].trim()
  if (s.length > 16) { const w = s.split(' '); s = (w[0].length <= 2 && w[1] ? w[0] + ' ' + w[1] : w[0]) }
  return s
}
const rowOfV4 = k => (V4_ROW.find(([re]) => re.test(k)) || [null, 'V4'])[1]

export function atomLabel(atom) {
  const raw = atom
  if (atom.startsWith('v4:')) {
    const k = atom.slice(3), g = CAT?.[k]
    const row = rowOfV4(k)   // V4 catalogue copy of a row → marked, so it is not confused with the engine mark of the same name
    return { row: row === 'V4' ? 'V4' : `V4·${row}`, label: g ? short(g.label) : k, cls: g?.cls || 'text-slate-200', full: g?.label || k, raw }
  }
  if (atom.startsWith('sig_')) {
    const k = atom.slice(4), g = CAT?.[k] || CAT?.['_' + k]
    return { row: 'T/Z', label: g ? short(g.label) : k.toUpperCase(), cls: g?.cls || 'text-slate-200', full: g?.label || k, raw }
  }
  if (atom.startsWith('T|')) {
    const [, row, tok] = atom.split('|')
    return { row, label: tok, cls: 'text-slate-200', full: `${row} → ${tok}`, raw }
  }
  const i = atom.indexOf(':')
  if (i > 0) {
    const fam = atom.slice(0, i), tok = atom.slice(i + 1), g = fam === 'combo_sig' ? CAT?.[tok.toLowerCase()] : null
    return { row: FAM_ROW[fam] || fam, label: g ? short(g.label) : tok, cls: g?.cls || (fam.startsWith('EDGE') ? 'text-purple-300' : 'text-slate-200'), full: g?.label || tok, raw }
  }
  return { row: '', label: atom, cls: 'text-slate-200', full: atom, raw }
}

// re-render once the catalogue chunk has loaded
export function useAtomLabels() {
  const [, set] = useState(0)
  useEffect(() => { if (!CAT) loadCatalogue().then(() => set(x => x + 1)) }, [])
  return atomLabel
}
