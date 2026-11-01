import { useEffect, useMemo, useState } from 'react'
import { api } from '../api'

// 🌍 every FX pair, metal (XAUUSD, XAGUSD…) and crypto pair Massive serves — one grouped-daily table
// (backend/global_markets_api.py). Click a row → Superchart. Display only: no signal/edge here was measured on these.
const KINDS = [
  { id: 'all',      label: 'All' },
  { id: 'metal',    label: '🥇 Metals' },
  { id: 'fx_major', label: '💱 FX majors' },
  { id: 'fx',       label: '🌐 FX all' },
  { id: 'crypto',   label: '🪙 Crypto' },
]
const COLS = [
  { key: 'symbol',     label: 'Symbol' },
  { key: 'kind',       label: 'Type' },
  { key: 'close',      label: 'Last',  num: true },
  { key: 'chg_1d',     label: '1D %',  num: true },
  { key: 'chg_5d',     label: '5D %',  num: true },
  { key: 'range',      label: 'Day range', num: true },
  { key: 'dollar_vol', label: '$ vol (crypto)', num: true },
  { key: 'date',       label: 'Bar date' },
]

const fmtPx = v => v == null ? '—' : v >= 1000 ? v.toLocaleString(undefined, { maximumFractionDigits: 2 })
  : v >= 1 ? v.toFixed(4).replace(/0+$/, '').replace(/\.$/, '') : v.toPrecision(4)
const fmtVol = v => v == null ? '' : v >= 1e9 ? `${(v / 1e9).toFixed(1)}B` : v >= 1e6 ? `${(v / 1e6).toFixed(1)}M` : v >= 1e3 ? `${(v / 1e3).toFixed(0)}K` : String(v)
const pctCls = v => v == null ? 'text-md-on-surface-var' : v > 0 ? 'text-green-400' : v < 0 ? 'text-red-400' : 'text-md-on-surface-var'

export default function GlobalMarketsPanel({ onOpenChart }) {
  const [data, setData] = useState(null)
  const [err, setErr] = useState(null)
  const [kind, setKind] = useState(() => { try { return localStorage.getItem('gm_kind') || 'metal' } catch { return 'metal' } })
  const [q, setQ] = useState('')
  const [sort, setSort] = useState({ key: null, dir: -1 })

  useEffect(() => {
    // the backend never blocks: it serves the last table and refreshes behind it; only the very first build
    // (no snapshot on disk yet) answers {building: true} — poll every 10 s until it lands, then every 15 min
    let live = true, t = null
    const load = () => api.globalMarkets()
      .then(d => { if (!live) return; if (!d.building) setData(d); setErr(d.error || null); t = setTimeout(load, d.building ? 10_000 : 15 * 60_000) })
      .catch(e => { if (live) { setErr(String(e)); t = setTimeout(load, 30_000) } })
    load()
    return () => { live = false; clearTimeout(t) }
  }, [])
  useEffect(() => { try { localStorage.setItem('gm_kind', kind) } catch {} }, [kind])

  const counts = useMemo(() => {
    const c = { all: 0 }
    for (const r of data?.rows || []) { c[r.kind] = (c[r.kind] || 0) + 1; c.all++ }
    c.fx = (c.fx || 0) + (c.fx_major || 0)          // "FX all" includes the majors
    return c
  }, [data])

  const rows = useMemo(() => {
    const s = q.trim().toUpperCase()
    let r = (data?.rows || []).filter(x =>
      (kind === 'all' || x.kind === kind || (kind === 'fx' && x.kind === 'fx_major')) && (!s || x.symbol.includes(s)))
    r = r.map(x => ({ ...x, range: x.high && x.low && x.close ? 100 * (x.high - x.low) / x.close : null }))
    if (sort.key) {
      const k = sort.key
      r = [...r].sort((a, b) => {
        const va = a[k], vb = b[k]
        if (va == null) return 1
        if (vb == null) return -1
        return (va > vb ? 1 : va < vb ? -1 : 0) * sort.dir
      })
    }
    return r
  }, [data, kind, q, sort])

  const clickSort = k => setSort(s => s.key === k ? { key: k, dir: -s.dir } : { key: k, dir: COLS.find(c => c.key === k)?.num ? -1 : 1 })

  return (
    <div className="bg-md-surface-con rounded-xl border border-md-outline-var h-full flex flex-col overflow-hidden">
      <div className="flex flex-wrap items-center gap-2 px-4 py-3 border-b border-md-outline-var">
        <span className="font-semibold text-sm text-white mr-2">🌍 FX · Metals · Crypto</span>
        {KINDS.map(k => (
          <button key={k.id} onClick={() => setKind(k.id)}
            className={`text-xs px-2.5 py-1 rounded-full border ${kind === k.id
              ? 'bg-blue-600/30 border-blue-500 text-white' : 'border-md-outline-var text-md-on-surface-var hover:text-white'}`}>
            {k.label} <span className="opacity-60">{counts[k.id] ?? 0}</span>
          </button>
        ))}
        <input value={q} onChange={e => setQ(e.target.value)} placeholder="search e.g. XAU, EUR, BTC"
          className="ml-auto text-xs bg-md-surface-high border border-md-outline-var rounded px-2 py-1 text-white w-48" />
      </div>
      <div className="px-4 py-1.5 text-[11px] text-md-on-surface-var border-b border-md-outline-var">
        {data ? <>FX bar {data.dates?.fx?.[0] || '—'} · crypto bar {data.dates?.crypto?.[0] || '—'} · built {data.built} · click a row → 📋 Superchart (1D/1H/…).
          {' '}⚠️ display only — no signal or edge in this app was measured on FX/metals/crypto; FX volume is a tick count.</>
          : err ? <span className="text-red-400">{err}</span>
          : <span className="animate-pulse">loading… (the very first build ≈ 2 min — the FX plan allows 5 calls/min; after that it opens instantly)</span>}
      </div>
      <div className="flex-1 overflow-auto">
        <table className="w-full text-xs">
          <thead className="sticky top-0 bg-md-surface-con">
            <tr className="text-md-on-surface-var">
              {COLS.map(c => (
                <th key={c.key} onClick={() => clickSort(c.key)}
                  className={`px-3 py-2 font-medium cursor-pointer select-none hover:text-white ${c.num ? 'text-right' : 'text-left'}`}>
                  {c.label}{sort.key === c.key ? (sort.dir > 0 ? ' ▲' : ' ▼') : ''}
                </th>
              ))}
            </tr>
          </thead>
          <tbody className="divide-y divide-gray-800">
            {rows.map(r => (
              <tr key={r.ticker} onClick={() => onOpenChart?.(r.ticker)} className="hover:bg-md-surface-high cursor-pointer"
                title={`${r.ticker} — open in Superchart`}>
                <td className="px-3 py-1.5 font-bold text-white font-mono">{r.symbol}</td>
                <td className="px-3 py-1.5 text-md-on-surface-var">{KINDS.find(k => k.id === r.kind)?.label || r.kind}</td>
                <td className="px-3 py-1.5 text-right font-mono text-white">{fmtPx(r.close)}</td>
                <td className={`px-3 py-1.5 text-right font-mono ${pctCls(r.chg_1d)}`}>{r.chg_1d == null ? '—' : `${r.chg_1d > 0 ? '+' : ''}${r.chg_1d}`}</td>
                <td className={`px-3 py-1.5 text-right font-mono ${pctCls(r.chg_5d)}`}>{r.chg_5d == null ? '—' : `${r.chg_5d > 0 ? '+' : ''}${r.chg_5d}`}</td>
                <td className="px-3 py-1.5 text-right font-mono text-md-on-surface-var">{r.range == null ? '—' : `${r.range.toFixed(2)}%`}</td>
                <td className="px-3 py-1.5 text-right font-mono text-md-on-surface-var">{fmtVol(r.dollar_vol)}</td>
                <td className="px-3 py-1.5 text-md-on-surface-var">{r.date}</td>
              </tr>
            ))}
            {data && !rows.length && <tr><td colSpan={COLS.length} className="px-4 py-6 text-center text-md-on-surface-var">nothing matches</td></tr>}
          </tbody>
        </table>
      </div>
    </div>
  )
}
