import { useState, useEffect, useMemo, lazy, Suspense } from 'react'
const SuperchartPanel = lazy(() => import('./SuperchartPanel'))

// 📏 E200✓ — daily list (user 2026-12-26): returns over EMA200 confirmed in the last 10 sessions that still hold, and the bearish mirror.
// Backend: backend/ema200_hold.py, the same rule that prints E200✓ / E200✗ on the Superchart. Watchlist, not a buy signal.
const sel = 'px-1.5 py-1 text-xs rounded bg-md-surface-high border border-white/15 text-md-on-surface'
const pct = v => `${v > 0 ? '+' : ''}${v}%`
const dm = d => `${d.slice(8, 10)}.${d.slice(5, 7)}`
const px = v => Number(v).toFixed(v < 1 ? 4 : 2)
const SORTS = { ago: ['ახალი ჯერ', (a, b) => a.ago - b.ago || b.dist - a.dist], dist: ['დაშორება', (a, b) => b.dist - a.dist],
  dv: ['ბრუნვა', (a, b) => b.dollar_vol_m - a.dollar_vol_m] }

export default function Ema200HoldPanel() {
  const [data, setData] = useState(null)
  const [err, setErr] = useState(null)
  const [selected, setSelected] = useState(null)
  const [side, setSide] = useState(1)                       // 1 above, -1 below
  const [minPrice, setMinPrice] = useState(8)
  const [minDv, setMinDv] = useState(10)
  const [sort, setSort] = useState('ago')
  const [search, setSearch] = useState('')
  const [copied, setCopied] = useState(false)

  useEffect(() => {
    let dead = false
    fetch('/api/ema200-hold').then(r => r.json())
      .then(d => { if (!dead) { d.error ? setErr(d.error) : setData(d) } })
      .catch(e => !dead && setErr(String(e)))
    return () => { dead = true }
  }, [])

  const rows = useMemo(() => (data?.rows || []).filter(r => r.side === side && r.close >= minPrice && r.dollar_vol_m >= minDv
    && (!search || r.ticker.includes(search.toUpperCase()))).sort(SORTS[sort][1]), [data, side, minPrice, minDv, sort, search])
  useEffect(() => { if (rows.length && !rows.some(r => r.ticker === selected)) setSelected(rows[0].ticker) }, [rows, selected])
  const cur = rows.find(r => r.ticker === selected)
  const copy = () => navigator.clipboard?.writeText(rows.map(r => r.ticker).join(',')).then(() => { setCopied(true); setTimeout(() => setCopied(false), 1500) })
  const up = side > 0
  const days = n => n === 0 ? 'ბოლო დღეს' : `${n} დღის წინ`

  return (
    <div className="flex h-[calc(100vh-118px)] min-h-[500px] overflow-hidden">
      <div className="w-[400px] shrink-0 border-r border-white/10 flex flex-col">
        <div className="p-3 border-b border-white/10 space-y-2">
          <div className="flex items-baseline gap-2">
            <span className="text-base font-bold text-md-on-surface">📏 E200✓</span>
            <span className="text-xs text-md-on-surface-var">{data ? `${data.as_of}-ის დახურვა` : err ? '' : 'ითვლება…'}</span>
          </div>
          <div className="text-xs text-md-on-surface-var leading-snug">
            {up ? 'ფასი EMA200-ის ზემოთ დაბრუნდა, 10 დღე ზედიზედ იქ დაიხურა, გამოჩნდა GAP↑, RS და PREP და 2 ATR-ით მაინც მოშორდა. 2004–2026: 66 % შემდეგ 60 დღესაც ზემოთ დარჩა, უნიშნოებიდან 45 %.'
              : 'იგივე შებრუნებული: ფასი EMA200-ის ქვემოთ დამკვიდრდა. 2004–2026: 57 % შემდეგ 60 დღესაც ქვემოთ დარჩა, უნიშნოებიდან 40 %. შორტი საშუალოდ წაგებიანი იყო.'}
            {' '}სადამკვირვებლო სიაა, არა სავაჭრო სიგნალი.
          </div>
          <div className="flex gap-3 text-sm">
            {[[1, 'E200✓ ზემოთ'], [-1, 'E200✗ ქვემოთ']].map(([k, t]) => (
              <button key={k} onClick={() => setSide(k)} aria-pressed={side === k}
                className={side === k ? 'font-bold text-md-on-surface underline underline-offset-4' : 'text-md-on-surface-var hover:text-md-on-surface'}>{t}</button>
            ))}
          </div>
          <div className="flex flex-wrap gap-2 items-center text-xs text-md-on-surface-var">
            <label>ფასი ≥ <select className={sel} value={minPrice} onChange={e => setMinPrice(Number(e.target.value))}>
              {[1, 3, 8, 21, 89].map(v => <option key={v} value={v}>${v}</option>)}</select></label>
            <label>ბრუნვა დღეში ≥ <select className={sel} value={minDv} onChange={e => setMinDv(Number(e.target.value))}>
              {[1, 5, 10, 50].map(v => <option key={v} value={v}>${v}M</option>)}</select></label>
            <label>რიგი <select className={sel} value={sort} onChange={e => setSort(e.target.value)}>
              {Object.entries(SORTS).map(([k, x]) => <option key={k} value={k}>{x[0]}</option>)}</select></label>
          </div>
          <div className="flex gap-2">
            <input value={search} onChange={e => setSearch(e.target.value)} placeholder="ტიკერი…" className={`flex-1 ${sel}`} />
            <button onClick={copy} disabled={!rows.length} title="ტიკერების კოპირება TradingView-ს სიისთვის" className={`${sel} hover:bg-white/10`}>
              {copied ? '✓ დაკოპირდა' : `📋 ${rows.length}`}</button>
          </div>
        </div>
        <div className="flex-1 overflow-y-auto">
          {err && <div className="p-3 text-rose-300 text-xs">სია ვერ ჩაიტვირთა: {err}</div>}
          {data && !rows.length && <div className="p-3 text-xs text-md-on-surface-var">არცერთი აქცია ამ ფილტრით</div>}
          {rows.map(r => (
            <button key={r.ticker} onClick={() => setSelected(r.ticker)}
              className={`block w-full text-left px-3 py-1.5 border-b border-white/5 hover:bg-white/5 ${r.ticker === selected ? 'bg-white/10' : ''}`}>
              <div className="flex items-baseline gap-2 text-sm">
                <span className="font-bold text-md-on-surface">{r.ticker}</span>
                <span className="text-xs text-md-on-surface">EMA200-დან {pct(r.over_pct)}</span>
                <span className="ml-auto text-xs text-md-on-surface-var">${px(r.close)}</span>
              </div>
              <div className="text-xs text-md-on-surface">დაბრუნდა {dm(r.back)} → ნიშანი {dm(r.date)} · {r.dist} ATR · მას შემდეგ {pct(r.since_pct)}</div>
              <div className="text-xs text-md-on-surface-var">{days(r.ago)} · EMA200 {px(r.ema200)}{r.report ? ` · ანგარიში ≈ ${r.report}` : ''}{r.seam ? ' · ⚠ შესაძლოა სპლიტი' : ''}</div>
            </button>
          ))}
        </div>
      </div>
      <div className="flex-1 min-w-0 overflow-y-auto p-3">
        {cur ? (
          <>
            <div className="mb-2 flex items-baseline gap-3 flex-wrap text-sm">
              <span className="text-lg font-bold text-md-on-surface">{cur.ticker}</span>
              <span className="text-md-on-surface-var">{cur.name}{cur.sector ? ` · ${cur.sector}` : ''}</span>
            </div>
            <Suspense fallback={<div className="text-sm text-md-on-surface-var p-2">Superchart იტვირთება…</div>}>
              <SuperchartPanel key={cur.ticker} initialTicker={cur.ticker} initialTf="1d" />
            </Suspense>
          </>
        ) : <div className="text-sm text-md-on-surface-var">{err ? '' : data ? 'ამ ფილტრით აქცია არ არის.' : 'ითვლება…'}</div>}
      </div>
    </div>
  )
}
