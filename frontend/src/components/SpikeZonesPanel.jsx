import { useState, useEffect, useMemo } from 'react'
import { lazy, Suspense } from 'react'
// 2026-11-10 (user "am ganyofilebebs minda rom supercharti qondet zustad"): the full Superchart replaces the tab's own chart;
// the tab's overlays go in through chartExtra. Lazy — SuperchartPanel is the app's heaviest chunk.
const SuperchartPanel = lazy(() => import('./SuperchartPanel'))
const SC_FALLBACK = <div className="text-[11px] text-md-on-surface-var p-2">Superchart იტვირთება…</div>
import SpikeRetestView, { SPIKE_TF, approx } from './SpikeRetestView'
import { zoneColor } from '../utils/zoneColors'

// 🔁 Spike-Zones — repeated volume spikes inside ONE price band, spread over months (AXTI 2025: $2.2-2.6,
// 02-19 ×4 · 06-12 ×11 · 08-20 ×10). A watchlist filter: the heavy-volume ceiling cousin SHELF_BREAK_V1 was 0/3 NULL.
const REL = {
  inside: { color: '#22c55e', shape: '●', label: 'IN', text: 'close inside the band' },
  above:  { color: '#38bdf8', shape: '↑', label: 'AB', text: 'close above the band' },
  below:  { color: '#f472b6', shape: '↓', label: 'BL', text: 'close below the band' },
}
const SORTS = {
  eps:    { label: 'episodes', fn: (a, b) => b.n_episodes - a.n_episodes || b.sum_vol_mult - a.sum_vol_mult },
  near:   { label: 'nearest',  fn: (a, b) => Math.abs(a.dist_pct) - Math.abs(b.dist_pct) || b.n_episodes - a.n_episodes },
  recent: { label: 'last spike', fn: (a, b) => a.bars_since_last - b.bars_since_last },
  vol:    { label: 'Σ vol×',   fn: (a, b) => b.sum_vol_mult - a.sum_vol_mult },
}
const sel = 'px-1.5 py-0.5 text-[11px] rounded bg-md-surface-high border border-white/10 text-md-on-surface'
const fmtPct = (v) => v == null ? '—' : `${v > 0 ? '+' : ''}${Number(v).toFixed(1)}%`

const MODES = { zones: '🔁 Spike-Zones', retest: '↩️ Spike-Retest' }

export default function SpikeZonesPanel() {
  const [mode, setMode] = useState(() => { try { return localStorage.getItem('spikezones.mode') || 'zones' } catch { return 'zones' } })
  const [tf, setTf] = useState(() => { try { const t = localStorage.getItem('spikezones.tf'); return SPIKE_TF[t] ? t : '1d' } catch { return '1d' } })
  const pick = (m) => { setMode(m); try { localStorage.setItem('spikezones.mode', m) } catch {} }
  const pickTf = (t) => { setTf(t); try { localStorage.setItem('spikezones.tf', t) } catch {} }
  const switcher = (
    <div className="flex gap-1 items-center">
      {Object.entries(MODES).map(([k, v]) => (
        <button key={k} onClick={() => pick(k)}
          className={`px-2 py-0.5 rounded text-sm font-bold border ${mode === k ? 'bg-violet-900/40 border-violet-500 text-white' : 'border-white/10 text-md-on-surface-var hover:text-white'}`}>{v}</button>
      ))}
      <div className="ml-auto flex gap-0.5">
        {Object.entries(SPIKE_TF).map(([k, v]) => (
          <button key={k} onClick={() => pickTf(k)} title={k === '1h' || k === '4h' ? `${k.toUpperCase()}: spike = volume vs the same bar of the session over the prior 20 sessions` : undefined}
            className={`px-1.5 py-0.5 rounded text-[11px] font-mono border ${tf === k ? 'bg-sky-900/50 border-sky-500 text-sky-100' : 'border-white/10 text-md-on-surface-var hover:text-white'}`}>{v.label}</button>
        ))}
      </div>
    </div>
  )
  // key = remount on a tf switch, so each tf starts from its own default windows
  return mode === 'retest' ? <SpikeRetestView key={tf} tf={tf} switcher={switcher} /> : <ZonesView key={tf} tf={tf} switcher={switcher} />
}

function ZonesView({ switcher, tf = '1d' }) {
  const cfg = SPIKE_TF[tf]
  const [params, setParams] = useState({ lookback: cfg.lookbackDef, vol_x: 3, min_eps: 3, min_span: cfg.spanDef })
  const [data, setData] = useState(null)
  const [err, setErr] = useState(null)
  const [loading, setLoading] = useState(false)
  const [selected, setSelected] = useState(null)
  const [relF, setRelF] = useState({ inside: true, above: true, below: true })
  const [maxDist, setMaxDist] = useState(15)          // |distance to band| ≤ X %  (0 = any)
  const [maxWidth, setMaxWidth] = useState(30)        // band width ≤ X % — "one price range", not a whole pump (0 = any)
  const [minPrice, setMinPrice] = useState(1)
  const [minDv, setMinDv] = useState(0.5)             // $M avg daily dollar volume
  const [minAtr, setMinAtr] = useState(cfg.atrDef)    // ATR % of this tf's bar — hides SPAC-like $10 shells
  const [hideSeam, setHideSeam] = useState(true)
  const [sortKey, setSortKey] = useState('eps')
  const [search, setSearch] = useState('')
  const [copied, setCopied] = useState(false)

  const qs = `?lookback=${params.lookback}&vol_x=${params.vol_x}&min_eps=${params.min_eps}&min_span=${params.min_span}&tf=${tf}`
  useEffect(() => {
    let dead = false
    setLoading(true); setErr(null)
    fetch(`/api/spike-zones/scan${qs}`).then(r => r.json())
      .then(d => { if (!dead) { d.error ? setErr(d.error) : setData(d) } })
      .catch(e => !dead && setErr(String(e)))
      .finally(() => !dead && setLoading(false))
    return () => { dead = true }
  }, [qs])

  const rows = useMemo(() => {
    const arr = (data?.rows || []).filter(r =>
      relF[r.rel]
      && (!maxDist || Math.abs(r.dist_pct) <= maxDist)
      && (!maxWidth || (r.zone_width_pct ?? 999) <= maxWidth)
      && r.close >= minPrice && (r.dollar_vol_m ?? 0) >= minDv && (r.atr_pct ?? 0) >= minAtr
      && (!hideSeam || !r.seam)
      && (!search || r.ticker.includes(search.toUpperCase())))
    return arr.sort(SORTS[sortKey].fn)
  }, [data, relF, maxDist, maxWidth, minPrice, minDv, minAtr, hideSeam, sortKey, search])

  useEffect(() => {
    if (rows.length && !rows.some(r => r.ticker === selected)) setSelected(rows[0].ticker)
  }, [rows, selected])

  const tickers = [...new Set(rows.map(r => r.ticker))]
  const copy = () => {
    navigator.clipboard?.writeText(tickers.join(',')).then(() => { setCopied(true); setTimeout(() => setCopied(false), 1500) })
  }
  const setP = (k) => (e) => setParams(p => ({ ...p, [k]: Number(e.target.value) }))
  const selZones = (data?.rows || []).filter(r => r.ticker === selected).sort((a, b) => a.zone_rank - b.zone_rank)

  return (
    <div className="flex h-[calc(100vh-118px)] min-h-[500px] overflow-hidden">   {/* own height: the list and the chart scroll separately, the chart stays in view */}
      <div className="w-[420px] shrink-0 border-r border-white/10 flex flex-col">
        <div className="p-3 border-b border-white/10 space-y-2">
          {switcher}
          <div className="text-xs text-md-on-surface-var">
            {loading ? 'scanning…' : data ? `as-of ${data.as_of} · ${tickers.length} tickers · ${rows.length} zones (of ${data.count})` : ''}
          </div>
          <div className="text-[10px] text-md-on-surface-var leading-snug">
            ერთ ფასის დიაპაზონში რამდენიმე თვის განმავლობაში განმეორებული მოცულობის სპაიკები.
            სადამკვირვებლო სიაა, არა შესყიდვის სიგნალი (SHELF_BREAK_V1 = 0/3 NULL).
          </div>
          <div className="flex flex-wrap gap-1.5 items-center text-[11px] text-md-on-surface-var">
            <label>window <select className={sel} value={params.lookback} onChange={setP('lookback')}>
              {cfg.lookback.map(v => <option key={v} value={v}>{v} bars ({approx(tf, v)})</option>)}</select></label>
            <label>spike ≥ <select className={sel} value={params.vol_x} onChange={setP('vol_x')}>
              {[2, 3, 5].map(v => <option key={v} value={v}>×{v}</option>)}</select></label>
            <label>episodes ≥ <select className={sel} value={params.min_eps} onChange={setP('min_eps')}>
              {[2, 3, 4, 5].map(v => <option key={v} value={v}>{v}</option>)}</select></label>
            <label>span ≥ <select className={sel} value={params.min_span} onChange={setP('min_span')}>
              {cfg.span.map(v => <option key={v} value={v}>{v} bars ({approx(tf, v)})</option>)}</select></label>
          </div>
          <div className="flex flex-wrap gap-1.5 items-center text-[11px] text-md-on-surface-var">
            {Object.entries(REL).map(([k, v]) => (
              <button key={k} title={v.text} onClick={() => setRelF(s => ({ ...s, [k]: !s[k] }))}
                className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${relF[k] ? 'bg-md-surface-high border-white/30' : 'opacity-40 bg-md-surface border-white/10'}`}
                style={relF[k] ? { color: v.color } : {}}>{v.shape} {v.label}</button>
            ))}
            <label>dist ≤ <select className={sel} value={maxDist} onChange={e => setMaxDist(Number(e.target.value))}>
              {[5, 10, 15, 25, 0].map(v => <option key={v} value={v}>{v ? `${v}%` : 'any'}</option>)}</select></label>
            <label title="band width (top / bottom − 1)">width ≤ <select className={sel} value={maxWidth} onChange={e => setMaxWidth(Number(e.target.value))}>
              {[10, 20, 30, 50, 0].map(v => <option key={v} value={v}>{v ? `${v}%` : 'any'}</option>)}</select></label>
            <label>sort <select className={sel} value={sortKey} onChange={e => setSortKey(e.target.value)}>
              {Object.entries(SORTS).map(([k, v]) => <option key={k} value={k}>{v.label}</option>)}</select></label>
          </div>
          <div className="flex flex-wrap gap-1.5 items-center text-[11px] text-md-on-surface-var">
            <label>$ ≥ <select className={sel} value={minPrice} onChange={e => setMinPrice(Number(e.target.value))}>
              {[0, 1, 2, 5, 10, 21].map(v => <option key={v} value={v}>{v}</option>)}</select></label>
            <label>$vol ≥ <select className={sel} value={minDv} onChange={e => setMinDv(Number(e.target.value))}>
              {[0, 0.5, 1, 5, 20].map(v => <option key={v} value={v}>{v}M</option>)}</select></label>
            <label title={`ATR of one ${cfg.label} bar as % of price — hides $10 SPAC shells`}>ATR ≥ <select className={sel} value={minAtr} onChange={e => setMinAtr(Number(e.target.value))}>
              {cfg.atr.map(v => <option key={v} value={v}>{v}%</option>)}</select></label>
            <label className="flex items-center gap-1" title="an open ≥ 3× or ≤ ⅓ of the prior close in the window — an unadjusted split suspect">
              <input type="checkbox" checked={hideSeam} onChange={e => setHideSeam(e.target.checked)} />hide split?</label>
          </div>
          <div className="flex gap-1.5">
            <input value={search} onChange={e => setSearch(e.target.value)} placeholder="Search ticker…"
              className="flex-1 px-2 py-1 text-xs rounded bg-md-surface-high border border-white/10 text-md-on-surface placeholder-md-on-surface-var/50" />
            <button onClick={copy} disabled={!tickers.length} title="copy the filtered tickers (comma-separated) for a TradingView watchlist"
              className="px-2 py-1 text-[11px] rounded border border-white/15 bg-md-surface-high hover:bg-white/10">
              {copied ? '✓ copied' : `📋 ${tickers.length}`}</button>
          </div>
        </div>

        <div className="flex-1 overflow-y-auto">
          {err && <div className="p-3 text-rose-300 text-xs font-mono">{err}</div>}
          {rows.map(r => {
            const rel = REL[r.rel]
            const isSel = r.ticker === selected
            return (
              <div key={`${r.ticker}-${r.zone_rank}`} onClick={() => setSelected(r.ticker)}
                className={`px-3 py-1.5 cursor-pointer border-b border-white/5 hover:bg-white/5 ${isSel ? 'bg-violet-900/30 border-l-2 border-l-violet-500' : ''}`}>
                <div className="flex items-baseline gap-2">
                  <span className="font-bold text-emerald-300">{r.ticker}</span>
                  {r.zone_rank > 1 && <span className="text-[10px] font-mono" style={{ color: zoneColor(r.zone_rank - 1) }}>Z{r.zone_rank}</span>}
                  <span className="text-[10px] font-mono text-amber-300" title="distinct spike episodes in the band">{r.n_episodes}× spike</span>
                  <span style={{ color: rel.color }} className="text-[10px] font-mono" title={rel.text}>{rel.shape} {rel.label} {r.rel !== 'inside' ? fmtPct(r.dist_pct) : ''}</span>
                  <span className="text-[10px] text-md-on-surface-var ml-auto">${r.close}</span>
                </div>
                <div className="mt-0.5 text-[10px] text-md-on-surface-var font-mono">
                  ${r.zone_low}–${r.zone_high} · {r.first_spike} → {r.last_spike} ({r.bars_since_last}b ago) · vol× {r.spike_mults.join(' ')}
                </div>
                <div className="text-[10px] text-md-on-surface-var/70 truncate">
                  width {r.zone_width_pct}% · visits {r.visits} · ATR {r.atr_pct}% · ${r.dollar_vol_m}M/d{r.sector ? ` · ${r.sector}` : ''}{r.seam ? ' · ⚠ split?' : ''}
                </div>
              </div>
            )
          })}
          {data && !rows.length && !loading && <div className="p-4 text-xs text-md-on-surface-var italic">No tickers match filters.</div>}
        </div>
      </div>

      <div className="flex-1 overflow-y-auto p-3">
        {selected ? (
          <>
            <div className="mb-2 flex items-baseline gap-3 flex-wrap">
              <span className="text-lg font-bold text-emerald-300">{selected}</span>
              <span className="text-xs text-md-on-surface-var">{selZones[0]?.name}</span>
              {selZones.map(z => (
                <span key={z.zone_rank} className="text-[11px] font-mono" style={{ color: zoneColor(z.zone_rank - 1) }}>
                  Z{z.zone_rank} ${z.zone_low}–${z.zone_high} ({z.zone_width_pct}%) · {z.n_episodes} episodes · span {z.span_bars}b · visits {z.visits}
                </span>
              ))}
            </div>
            <div className="rounded-lg overflow-hidden border border-white/10 mb-3">
              <Suspense fallback={SC_FALLBACK}>
                <SuperchartPanel key={`${selected}|${tf}`} initialTicker={selected} initialTf={tf}
                  chartExtra={{ dbIntraday: true, zoneSource: 'spike', zoneQuery: qs }} />
              </Suspense>
            </div>
            <div className="text-[11px] text-md-on-surface-var leading-relaxed">
              სპაიკი = მოცულობა ≥ ×{params.vol_x} {tf === '1h' || tf === '4h' ? 'სესიის იმავე ბარის ბოლო 20 სესიის საშუალოზე' : '20-ბარიან საშუალოზე'} · ≤ {cfg.gap} ბარით დაშორებული სპაიკები ერთი ეპიზოდია ·
              ზონა = ფასი, რომელსაც ≥ {params.min_eps} სხვადასხვა ეპიზოდის ბარი ფარავს, პირველიდან ბოლომდე ≥ {params.min_span} ბარი ·
              ზოლი = ამ ბარების low-ებისა და high-ების მედიანა · visits = რამდენჯერ დაბრუნდა close ზოლში მის გარეთ ყოფნის შემდეგ.
              ფერადი სანთლები = ზონის სპაიკ-ბარები.
            </div>
          </>
        ) : (
          <div className="text-sm text-md-on-surface-var italic">{loading ? 'Scanning…' : 'Pick a ticker on the left.'}</div>
        )}
      </div>
    </div>
  )
}
