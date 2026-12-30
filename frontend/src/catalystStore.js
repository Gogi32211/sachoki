// catalystStore.js — possible reason of a move + Reddit mentions for every ticker (backend/catalyst.py, 2026-12-30).
// One /api/catalyst/all answer serves the Ultra columns, filters, sort, CSV and the sector line. Display only, not a signal.
let data = null
let moves = {}          // {ticker: {rt_chg_pct, pm_chg_pct}} from the Ultra live prices: "no reason seen" needs today's move
let pending = null
const subs = new Set()
export const BIG = 10   // % — below this nobody looks for a reason

export function requestCatalyst() {
  if (pending) return pending
  pending = fetch('/api/catalyst/all').then(r => r.json())
    .then(d => { if (d && !d.error) { data = d; subs.forEach(fn => fn()) } })
    .catch(() => {})
    .finally(() => { pending = null })
  return pending
}
export const subscribeCatalyst = (fn) => { subs.add(fn); return () => { subs.delete(fn) } }
export const catalyst = () => data
export const catalystOf = (t) => data?.rows?.[t] ?? null
export const setMoves = (m) => { moves = m || {}; subs.forEach(fn => fn()) }
export const moveOf = (t, fallback) => moves[t]?.rt_chg_pct ?? moves[t]?.pm_chg_pct ?? fallback ?? null

export const reasonsOf = (t) => (catalystOf(t)?.w ?? []).filter(e => e.r)
export const noReason = (t, change) => !!data && Math.abs(moveOf(t, change) ?? 0) >= BIG && !reasonsOf(t).length
// b = [mentions in 24 h, the 24 h before (null = was not in the list), rank, 1 = the word usually means something else]
export function buzzDir(b) {
  if (!b) return null
  const [m, old] = b
  if (old == null || old === 0) return m >= 3 ? 'new' : null
  if (m >= 5 && m >= 2 * old) return 'up'
  if (old >= 10 && m <= old / 2) return 'down'
  return null
}

// filters: before the map arrives they must not empty the table
export function whyHit(r, kind) {
  if (!data) return true
  const w = catalystOf(r.ticker)?.w ?? []
  if (kind === 'any') return w.some(e => e.r)
  if (kind === 'none') return noReason(r.ticker, r.change_pct)
  return w.some(e => e.k === kind)
}
export function buzzHit(r, kind) {
  if (!data) return true
  const b = catalystOf(r.ticker)?.b
  if (!b || b[3]) return false
  return kind === 'many' ? b[0] >= 10 : buzzDir(b) === kind
}
export const whySort = (r) => reasonsOf(r.ticker).length * 1000 + (catalystOf(r.ticker)?.w?.length ? 500 : 0) + (noReason(r.ticker, r.change_pct) ? 100 : 0)
export const buzzSort = (r) => { const b = catalystOf(r.ticker)?.b; return !b || b[3] ? -1 : b[0] }
export const whyText = (t) => (catalystOf(t)?.w ?? []).map(e => `${e.t} ${e.x}`).join(' | ')
export const buzzText = (t) => { const b = catalystOf(t)?.b; return b ? [b[0], b[1] ?? ''] : ['', ''] }
