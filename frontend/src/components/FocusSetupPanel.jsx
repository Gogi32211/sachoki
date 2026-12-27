import { useState, useEffect, useMemo, lazy, Suspense } from 'react'
const SuperchartPanel = lazy(() => import('./SuperchartPanel'))

// 🚩 Focus Setup — the daily list of the "Focus on one setup" chain (user 2026-12-26). Backend: backend/focus_setup.py, the same rules
// that print ①②③④ on the Superchart. Watchlist, not a buy signal.
const STEPS = {
  5: ['↑↓', 'შემობრუნება', '①-ის დიდი მოცულობის დონე ბოლო 5 დღეში დაიკარგა; მხარე = საით წავიდა ფასი'],
  4: ['④', 'გარღვევა', 'დახურვა პაუზის ხაზის მიღმა ბოლო 5 დღეში'],
  3: ['③', 'ვიწრო პაუზა', 'ელოდება დახურვას ხაზის მიღმა; მოძრაობის პირველი პაუზები თავშია'],
  2: ['②', 'დიდი მოძრაობა', 'ბოლო 15 დღეში, EMA20-ს ჯერ იცავს; პაუზა შეიძლება გაჩნდეს'],
  1: ['①', 'დიდი მოცულობა', 'პირველი ძლიერი დღე ბოლო 5 დღეში'],
}
const sel = 'px-1.5 py-1 text-xs rounded bg-md-surface-high border border-white/15 text-md-on-surface'
const pct = v => `${v > 0 ? '+' : ''}${v}%`
const dm = d => `${d.slice(8, 10)}.${d.slice(5, 7)}`
const px = v => Number(v).toFixed(v < 1 ? 4 : 2)

export default function FocusSetupPanel() {
  const [data, setData] = useState(null)
  const [err, setErr] = useState(null)
  const [selected, setSelected] = useState(null)
  const [side, setSide] = useState(1)                       // 1 up, -1 down
  const [steps, setSteps] = useState({ 5: true, 4: true, 3: true, 2: true, 1: false })
  const [minPrice, setMinPrice] = useState(8)
  const [minDv, setMinDv] = useState(10)
  const [minMove, setMinMove] = useState(20)
  const [search, setSearch] = useState('')
  const [copied, setCopied] = useState(false)

  useEffect(() => {
    let dead = false
    fetch('/api/focus-setup').then(r => r.json())
      .then(d => { if (!dead) { d.error ? setErr(d.error) : setData(d) } })
      .catch(e => !dead && setErr(String(e)))
    return () => { dead = true }
  }, [])

  const pool = useMemo(() => (data?.rows || []).filter(r => r.side === side && r.close >= minPrice && r.dollar_vol_m >= minDv
    && (r.move == null || Math.abs(r.move) >= minMove)
    && (!search || r.ticker.includes(search.toUpperCase()))), [data, side, minPrice, minDv, minMove, search])
  const rows = useMemo(() => pool.filter(r => steps[r.step]), [pool, steps])
  useEffect(() => { if (rows.length && !rows.some(r => r.ticker === selected)) setSelected(rows[0].ticker) }, [rows, selected])
  const cur = rows.find(r => r.ticker === selected)
  const copy = () => navigator.clipboard?.writeText(rows.map(r => r.ticker).join(',')).then(() => { setCopied(true); setTimeout(() => setCopied(false), 1500) })

  const accent = side > 0 ? 'text-yellow-200' : 'text-rose-200'
  const days = n => n === 0 ? 'ბოლო დღეს' : `${n} დღის წინ`
  const nth = r => r.n === 1 ? 'პირველი პაუზა' : `მე-${r.n} პაუზა`
  const status = r => r.step === 4 ? `${nth(r)} · ${r.how === 'volume' ? 'გარღვევა მოცულობით' : 'გარღვევა მოცულობის გარეშე'} · ${days(r.ago)}`
    : r.step === 3 ? `${nth(r)}, ${r.w} ბარი${r.ago ? `, დასრულდა ${days(r.ago)}` : ''} · ხაზამდე ${pct(r.to_line_pct)}` : days(r.ago)

  return (
    <div className="flex h-[calc(100vh-118px)] min-h-[500px] overflow-hidden">
      <div className="w-[400px] shrink-0 border-r border-white/10 flex flex-col">
        <div className="p-3 border-b border-white/10 space-y-2">
          <div className="flex items-baseline gap-2">
            <span className="text-base font-bold text-md-on-surface">🚩 Focus Setup</span>
            <span className="text-xs text-md-on-surface-var">{data ? `${data.as_of}-ის დახურვა` : err ? '' : 'ითვლება…'}</span>
          </div>
          <div className="text-xs text-md-on-surface-var leading-snug">
            ნაბიჯები მკაცრად რიგით: ① → ② → ③ → ④. სადამკვირვებლო სიაა, არა ყიდვის სიგნალი. 2004–2026: ხაზთან შესვლების 27 % დამთავრდა მოგებით, საშუალოდ −0.35 %.
          </div>
          <div className="flex gap-3 text-sm">
            {[[1, 'ზრდა'], [-1, 'ვარდნა']].map(([k, t]) => (
              <button key={k} onClick={() => setSide(k)} aria-pressed={side === k}
                className={side === k ? 'font-bold text-md-on-surface underline underline-offset-4' : 'text-md-on-surface-var hover:text-md-on-surface'}>{t}</button>
            ))}
          </div>
          <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-md-on-surface">
            {[4, 3, 2, 1, 5].map(k => (
              <label key={k} className="flex items-center gap-1 cursor-pointer" title={STEPS[k][2]}>
                <input type="checkbox" checked={steps[k]} onChange={() => setSteps(s => ({ ...s, [k]: !s[k] }))} />
                {STEPS[k][0]} {STEPS[k][1]} {pool.filter(r => r.step === k).length}
              </label>
            ))}
          </div>
          <div className="flex flex-wrap gap-2 items-center text-xs text-md-on-surface-var">
            <label>ფასი ≥ <select className={sel} value={minPrice} onChange={e => setMinPrice(Number(e.target.value))}>
              {[1, 3, 8, 21, 89].map(v => <option key={v} value={v}>${v}</option>)}</select></label>
            <label>ბრუნვა დღეში ≥ <select className={sel} value={minDv} onChange={e => setMinDv(Number(e.target.value))}>
              {[1, 5, 10, 50].map(v => <option key={v} value={v}>${v}M</option>)}</select></label>
            <label>მოძრაობა ≥ <select className={sel} value={minMove} onChange={e => setMinMove(Number(e.target.value))}>
              {[10, 20, 30, 50].map(v => <option key={v} value={v}>{v}%</option>)}</select></label>
          </div>
          <div className="flex gap-2">
            <input value={search} onChange={e => setSearch(e.target.value)} placeholder="ტიკერი…" className={`flex-1 ${sel}`} />
            <button onClick={copy} disabled={!rows.length} title="ტიკერების კოპირება TradingView-ს სიისთვის" className={`${sel} hover:bg-white/10`}>
              {copied ? '✓ დაკოპირდა' : `📋 ${rows.length}`}</button>
          </div>
        </div>
        <div className="flex-1 overflow-y-auto">
          {err && <div className="p-3 text-rose-300 text-xs">სია ვერ ჩაიტვირთა: {err}</div>}
          {[4, 3, 2, 1, 5].filter(k => steps[k]).map(k => {
            const g = rows.filter(r => r.step === k)
            return data && (
              <section key={k}>
                <h3 className="px-3 pt-3 pb-1 text-sm text-md-on-surface"><span className={`font-bold ${accent}`}>{STEPS[k][0]} {STEPS[k][1]}</span>
                  <span className="text-xs text-md-on-surface-var"> · {STEPS[k][2]}</span></h3>
                {!g.length && <div className="px-3 pb-2 text-xs text-md-on-surface-var">არცერთი აქცია ამ ფილტრით</div>}
                {g.map(r => (
                  <button key={`${r.ticker}-${r.step}`} onClick={() => setSelected(r.ticker)}
                    className={`block w-full text-left px-3 py-1.5 border-b border-white/5 hover:bg-white/5 ${r.ticker === selected ? 'bg-white/10' : ''}`}>
                    <div className="flex items-baseline gap-2 text-sm">
                      <span className="font-bold text-md-on-surface">{r.ticker}</span>
                      <span className="text-xs text-md-on-surface">{r.step === 5 ? '' : r.move != null ? pct(Math.round(r.move)) : `მოცულობა ${r.volx}×`}{r.hve ? ' · HVE' : ''}</span>
                      <span className="ml-auto text-xs text-md-on-surface-var">${px(r.close)}</span>
                    </div>
                    {r.line != null && <div className="text-xs text-md-on-surface">ხაზი <b>{px(r.line)}</b> · სტოპი <b>{px(r.stop)}</b> · რისკი {r.risk_pct}%</div>}
                    {r.step === 5 && <div className="text-xs text-md-on-surface">დაკარგული დონე <b>{px(r.level)}</b> · {side > 0 ? 'გაყიდვის' : 'ყიდვის'} ბარი {dm(r.big)}</div>}
                    {r.step !== 5 && r.one && <div className="text-xs text-md-on-surface">① {dm(r.one)} → ② {dm(r.two)}{r.step === 4 ? ` → ③ → ④ ${dm(r.date)}` : r.step === 3 ? ` → ③ ${dm(r.date)}` : ''}</div>}
                    <div className="text-xs text-md-on-surface-var">{status(r)}{r.report ? ` · ანგარიში ≈ ${r.report}` : ''}{r.seam ? ' · ⚠ შესაძლოა სპლიტი' : ''}</div>
                  </button>
                ))}
              </section>
            )
          })}
        </div>
      </div>
      <div className="flex-1 min-w-0 overflow-y-auto p-3">
        {cur ? (
          <>
            <div className="mb-2 flex items-baseline gap-3 flex-wrap text-sm">
              <span className="text-lg font-bold text-md-on-surface">{cur.ticker}</span>
              <span className="text-md-on-surface-var">{cur.name}{cur.sector ? ` · ${cur.sector}` : ''}</span>
              <span className={accent}>{STEPS[cur.step][0]} {STEPS[cur.step][1]}</span>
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
