import { useEffect, useMemo, useState } from 'react'

// ⚖️ VT panel + 📒 trade journal (user 2026-12-19: "ki, gaakete VT paneli da treidebis jurnali").
// VT = LEVER_VT_V1 rule: SPY weight = min(cap, 16 % / 20-day realised vol). Journal = the user's own real trades vs SPY.
// Backend: backend/vt_journal_api.py (journal stored locally in backend/data/trade_journal.json, never committed).

const BASE = import.meta.env.VITE_API_URL || ''
async function call(method, path, body) {
  const res = await fetch(BASE + path, {
    method, headers: body ? { 'Content-Type': 'application/json' } : {}, body: body ? JSON.stringify(body) : undefined,
  })
  if (!res.ok) throw new Error(`${res.status} ${await res.text()}`)
  return res.json()
}

const num = (v, d = 2) => (v == null || Number.isNaN(Number(v)) ? '—' : Number(v).toFixed(d))
const sg = (v, d = 2) => (v == null ? '—' : `${v >= 0 ? '+' : ''}${Number(v).toFixed(d)}`)
const usd = v => (v == null ? '—' : `${v < 0 ? '−' : ''}$${Math.abs(Number(v)).toLocaleString('en-US', { maximumFractionDigits: 0 })}`)
const tone = v => (v == null ? 'text-slate-300' : v >= 0 ? 'text-emerald-300' : 'text-red-300')

// ── small line chart (one axis, two series, hover crosshair) ────────────────
function Curve({ pts }) {
  const [hi, setHi] = useState(null)
  const W = 760, H = 190, P = { l: 44, r: 12, t: 10, b: 22 }
  const ys = pts.flatMap(p => [p.vt, p.spy])
  const lo = Math.min(...ys), up = Math.max(...ys)
  const x = i => P.l + (i / Math.max(1, pts.length - 1)) * (W - P.l - P.r)
  const y = v => P.t + (1 - (v - lo) / (up - lo || 1)) * (H - P.t - P.b)
  const path = k => pts.map((p, i) => `${i ? 'L' : 'M'}${x(i).toFixed(1)},${y(p[k]).toFixed(1)}`).join('')
  const ticks = [lo, (lo + up) / 2, up]
  const h = hi != null ? pts[hi] : null
  return (
    <div className="relative">
      <svg viewBox={`0 0 ${W} ${H}`} className="w-full h-auto"
        onMouseLeave={() => setHi(null)}
        onMouseMove={e => {
          const r = e.currentTarget.getBoundingClientRect()
          const fx = ((e.clientX - r.left) / r.width) * W
          setHi(Math.max(0, Math.min(pts.length - 1, Math.round(((fx - P.l) / (W - P.l - P.r)) * (pts.length - 1)))))
        }}>
        {ticks.map((t, i) => (
          <g key={i}>
            <line x1={P.l} x2={W - P.r} y1={y(t)} y2={y(t)} stroke="#334155" strokeWidth="1" />
            <text x={P.l - 6} y={y(t) + 4} textAnchor="end" fontSize="11" fill="#94a3b8">{((t - 1) * 100).toFixed(0)}%</text>
          </g>
        ))}
        <text x={P.l} y={H - 4} fontSize="11" fill="#94a3b8">{pts[0]?.d}</text>
        <text x={W - P.r} y={H - 4} fontSize="11" fill="#94a3b8" textAnchor="end">{pts[pts.length - 1]?.d}</text>
        <path d={path('spy')} fill="none" stroke="#94a3b8" strokeWidth="2" />
        <path d={path('vt')} fill="none" stroke="#38bdf8" strokeWidth="2" />
        {h && <line x1={x(hi)} x2={x(hi)} y1={P.t} y2={H - P.b} stroke="#cbd5e1" strokeWidth="1" strokeDasharray="3 3" />}
        {h && <circle cx={x(hi)} cy={y(h.vt)} r="4" fill="#38bdf8" stroke="#0f172a" strokeWidth="2" />}
        {h && <circle cx={x(hi)} cy={y(h.spy)} r="4" fill="#94a3b8" stroke="#0f172a" strokeWidth="2" />}
      </svg>
      {h && (
        <div className="absolute top-1 right-2 bg-slate-900/95 border border-slate-700 rounded px-2 py-1 text-xs text-slate-200 pointer-events-none">
          <div className="text-slate-400">{h.d}</div>
          <div>⚖️ VT: <b>{sg((h.vt - 1) * 100, 1)}%</b>{h.w != null && <span className="text-slate-400"> · წონა {Math.round(h.w * 100)}%</span>}</div>
          <div>SPY: <b>{sg((h.spy - 1) * 100, 1)}%</b></div>
        </div>
      )}
      <div className="flex gap-4 text-xs text-slate-300 mt-1">
        <span><span className="inline-block w-3 h-0.5 bg-sky-400 align-middle mr-1" />⚖️ VT წესი (ზოლით)</span>
        <span><span className="inline-block w-3 h-0.5 bg-slate-400 align-middle mr-1" />SPY</span>
      </div>
    </div>
  )
}

// ── ⚖️ VT ────────────────────────────────────────────────────────────────────
function VtSection() {
  const [d, setD] = useState(null)
  const [err, setErr] = useState(null)
  const [years, setYears] = useState(3)
  const [form, setForm] = useState({ capital: '', spy_shares: '', cap: 1.0, band: 0.1 })

  const load = (y = years) => call('GET', `/api/vt/today?years=${y}`).then(o => {
    setD(o); setErr(null)
    const s = o.state || {}
    setForm({ capital: s.capital ?? '', spy_shares: s.spy_shares ?? '', cap: s.cap ?? 1.0, band: s.band ?? 0.1 })
  }).catch(e => setErr(String(e)))
  useEffect(() => { load() }, [])   // eslint-disable-line react-hooks/exhaustive-deps

  const save = () => call('POST', '/api/vt/state', {
    capital: form.capital === '' ? null : Number(form.capital),
    spy_shares: form.spy_shares === '' ? null : Number(form.spy_shares),
    cap: Number(form.cap), band: Number(form.band),
  }).then(() => load()).catch(e => setErr(String(e)))

  if (err) return <div className="text-red-300 text-sm">VT: {err}</div>
  if (!d) return <div className="text-slate-400 text-sm">VT იტვირთება…</div>
  const a = d.action || {}
  const actTone = a.action === 'BUY' ? 'text-emerald-300' : a.action === 'SELL' ? 'text-amber-300' : 'text-slate-200'
  const p = d.period

  return (
    <section className="space-y-3">
      <h2 className="text-base font-semibold text-slate-100">⚖️ VT — დღეს რამდენი SPY</h2>

      <div className="flex flex-wrap gap-x-10 gap-y-2 items-end">
        <div>
          <div className="text-xs text-slate-400">სამიზნე წონა შემდეგ სესიაზე</div>
          <div className="text-3xl font-bold text-sky-300 font-mono">{Math.round(d.target_weight * 100)}%</div>
        </div>
        <div className="text-sm text-slate-300 space-y-0.5">
          <div>SPY რყევადობა (20 დღე): <b className="text-slate-100">{num(d.rv20_pct, 1)}%</b> · სამიზნე {d.target_vol_pct}%</div>
          <div>SPY {d.as_of}: <b className="text-slate-100">${num(d.spy_close)}</b> · T-bill {d.tbill_pct ?? '—'}%</div>
          <div className="text-slate-400">წესი: წონა = min({d.cap}, 16 % ÷ რყევადობა) · ცვლილება მხოლოდ თუ სხვაობა &gt; {Math.round(d.band * 100)} პპ</div>
        </div>
      </div>

      <div className="text-sm">
        <span className="text-slate-400">რა გავაკეთო: </span>
        <b className={actTone}>{a.text}</b>
        {a.held_weight != null && (
          <span className="text-slate-400"> · ახლა გაქვს {Math.round(a.held_weight * 100)}%, სამიზნე {a.target_shares} აქცია
            {a.borrow_usd > 0 && <> · ნასესხები {usd(a.borrow_usd)}</>}
          </span>
        )}
      </div>

      <div className="flex flex-wrap gap-3 items-end text-sm">
        <label className="flex flex-col text-xs text-slate-400">ანგარიში ($, SPY + ნაღდი)
          <input className="mt-0.5 w-36 bg-slate-900 border border-slate-600 rounded px-2 py-1 text-slate-100 text-sm"
            value={form.capital} onChange={e => setForm({ ...form, capital: e.target.value })} inputMode="decimal" />
        </label>
        <label className="flex flex-col text-xs text-slate-400">SPY აქციები ახლა
          <input className="mt-0.5 w-28 bg-slate-900 border border-slate-600 rounded px-2 py-1 text-slate-100 text-sm"
            value={form.spy_shares} onChange={e => setForm({ ...form, spy_shares: e.target.value })} inputMode="decimal" />
        </label>
        <label className="flex flex-col text-xs text-slate-400">მაქს. წონა
          <select className="mt-0.5 bg-slate-900 border border-slate-600 rounded px-2 py-1 text-slate-100 text-sm"
            value={form.cap} onChange={e => setForm({ ...form, cap: e.target.value })}>
            <option value={1.0}>100 % (ბერკეტის გარეშე)</option>
            <option value={1.5}>150 % (ბერკეტით)</option>
          </select>
        </label>
        <label className="flex flex-col text-xs text-slate-400">ზოლი
          <select className="mt-0.5 bg-slate-900 border border-slate-600 rounded px-2 py-1 text-slate-100 text-sm"
            value={form.band} onChange={e => setForm({ ...form, band: e.target.value })}>
            {[0, 0.05, 0.1, 0.15, 0.2].map(b => <option key={b} value={b}>{Math.round(b * 100)} პპ</option>)}
          </select>
        </label>
        <button onClick={save} className="px-3 py-1 rounded bg-sky-700 hover:bg-sky-600 text-white text-sm">შენახვა</button>
      </div>

      <div className="pt-2">
        <div className="flex items-center gap-3 text-sm text-slate-300 mb-1">
          <span>როგორ იმუშავებდა:</span>
          {[1, 3, 5, 10, 20].map(y => (
            <button key={y} onClick={() => { setYears(y); load(y) }}
              className={`px-2 py-0.5 rounded text-xs ${years === y ? 'bg-slate-600 text-white' : 'text-slate-300 hover:bg-slate-800'}`}>{y} წ</button>
          ))}
        </div>
        {d.curve?.length > 2 && <Curve pts={d.curve} />}
        <table className="text-sm mt-2">
          <thead><tr className="text-slate-400 text-xs">
            <th className="text-left pr-6 font-normal">{p.from} → {p.to}</th>
            <th className="text-right pr-6 font-normal">სულ</th><th className="text-right pr-6 font-normal">წელიწადში</th>
            <th className="text-right pr-6 font-normal">რყევადობა</th><th className="text-right font-normal">მაქს. ჩავარდნა</th>
          </tr></thead>
          <tbody className="font-mono">
            {[['⚖️ VT', p.vt], ['SPY', p.spy]].map(([n, s]) => (
              <tr key={n}><td className="pr-6 font-sans text-slate-200">{n}</td>
                <td className={`text-right pr-6 ${tone(s.total_pct)}`}>{sg(s.total_pct, 1)}%</td>
                <td className={`text-right pr-6 ${tone(s.cagr_pct)}`}>{sg(s.cagr_pct, 1)}%</td>
                <td className="text-right pr-6 text-slate-200">{num(s.vol_pct, 1)}%</td>
                <td className="text-right text-red-300">{num(s.max_dd_pct, 1)}%</td></tr>
            ))}
          </tbody>
        </table>
        <div className="text-xs text-slate-400 mt-1">
          ტრეიდები: {p.trades} ({p.trades_per_year}/წელი) · საშუალო წონა {Math.round(p.avg_weight * 100)}% ·
          SPY ფასით, დივიდენდის გარეშე (ორივე ხაზი ~1.5 %/წელი ნაკლებია) · ნაღდი ფული T-bill-ზე · ეს წესია, არა საინვესტიციო რჩევა.
          მიზანი: SPY-ის შემოსავალი ნაკლები ჩავარდნით — არა SPY-ზე მეტი ყოველ წელს.
        </div>
      </div>
    </section>
  )
}

// ── 📒 journal ───────────────────────────────────────────────────────────────
const EMPTY = { ticker: '', side: 'long', entry_date: '', entry_price: '', shares: '', exit_date: '', exit_price: '', setup: '', note: '' }

function TradeForm({ init, onSave, onCancel }) {
  const [f, setF] = useState(init)
  const inp = (k, w, ph, type = 'text') => (
    <input type={type} placeholder={ph} value={f[k] ?? ''} onChange={e => setF({ ...f, [k]: e.target.value })}
      className={`${w} bg-slate-900 border border-slate-600 rounded px-2 py-1 text-slate-100 text-sm`} />
  )
  const submit = () => onSave({
    ticker: f.ticker, side: f.side, entry_date: f.entry_date, entry_price: Number(f.entry_price), shares: Number(f.shares),
    exit_date: f.exit_date || null, exit_price: f.exit_price === '' || f.exit_price == null ? null : Number(f.exit_price),
    setup: f.setup || null, note: f.note || null,
  })
  return (
    <div className="flex flex-wrap gap-2 items-center text-sm py-2">
      {inp('ticker', 'w-20', 'ტიკერი')}
      <select value={f.side} onChange={e => setF({ ...f, side: e.target.value })}
        className="bg-slate-900 border border-slate-600 rounded px-2 py-1 text-slate-100 text-sm">
        <option value="long">long</option><option value="short">short</option>
      </select>
      <span className="text-xs text-slate-400">შესვლა</span>{inp('entry_date', 'w-36', '', 'date')}{inp('entry_price', 'w-24', 'ფასი')}
      {inp('shares', 'w-20', 'რაოდ.')}
      <span className="text-xs text-slate-400">გასვლა</span>{inp('exit_date', 'w-36', '', 'date')}{inp('exit_price', 'w-24', 'ფასი')}
      {inp('setup', 'w-32', 'რატომ (სიგნალი/ნიუსი)')}{inp('note', 'w-48', 'შენიშვნა')}
      <button onClick={submit} className="px-3 py-1 rounded bg-sky-700 hover:bg-sky-600 text-white">შენახვა</button>
      {onCancel && <button onClick={onCancel} className="px-2 py-1 text-slate-300 hover:text-white">გაუქმება</button>}
    </div>
  )
}

function SumRow({ label, s }) {
  if (!s || !s.n) return <tr><td className="pr-5 text-slate-200">{label}</td><td className="text-slate-500" colSpan={7}>—</td></tr>
  return (
    <tr className="font-mono">
      <td className="pr-5 font-sans text-slate-200">{label}</td>
      <td className="text-right pr-5 text-slate-200">{s.n}</td>
      <td className="text-right pr-5 text-slate-200">{s.win_pct}%</td>
      <td className={`text-right pr-5 ${tone(s.avg_ret_pct)}`}>{sg(s.avg_ret_pct)}%</td>
      <td className={`text-right pr-5 ${tone(s.pnl_usd)}`}>{usd(s.pnl_usd)}</td>
      <td className={`text-right pr-5 ${tone(s.spy_same_money_usd)}`}>{usd(s.spy_same_money_usd)}</td>
      <td className={`text-right pr-5 font-bold ${tone(s.excess_usd)}`}>{usd(s.excess_usd)}</td>
      <td className="text-right text-slate-200">{s.beat_spy_pct}%</td>
    </tr>
  )
}

function JournalSection() {
  const [d, setD] = useState(null)
  const [err, setErr] = useState(null)
  const [adding, setAdding] = useState(false)
  const [edit, setEdit] = useState(null)
  const load = () => call('GET', '/api/tradelog').then(o => { setD(o); setErr(null) }).catch(e => setErr(String(e)))
  useEffect(() => { load() }, [])
  const run = p => p.then(o => { setD(o); setErr(null); setAdding(false); setEdit(null) }).catch(e => setErr(String(e)))

  const rows = d?.trades || []
  const S = d?.summary || {}
  const sorted = useMemo(() => rows, [rows])

  return (
    <section className="space-y-3">
      <div className="flex items-center gap-4">
        <h2 className="text-base font-semibold text-slate-100">📒 ჩემი ტრეიდები vs SPY</h2>
        {!adding && <button onClick={() => setAdding(true)} className="px-3 py-1 rounded bg-sky-700 hover:bg-sky-600 text-white text-sm">+ ტრეიდი</button>}
      </div>
      {err && <div className="text-red-300 text-sm">{err}</div>}
      {adding && <TradeForm init={EMPTY} onSave={t => run(call('POST', '/api/tradelog', t))} onCancel={() => setAdding(false)} />}

      <table className="text-sm">
        <thead><tr className="text-slate-400 text-xs">
          <th className="text-left pr-5 font-normal" />
          <th className="text-right pr-5 font-normal">რაოდ.</th><th className="text-right pr-5 font-normal">მოგებიანი</th>
          <th className="text-right pr-5 font-normal">საშ. შედეგი</th><th className="text-right pr-5 font-normal">მოგება $</th>
          <th className="text-right pr-5 font-normal" title="იგივე თანხა იგივე დღეებში SPY-ში">SPY იმავე ფულით</th>
          <th className="text-right pr-5 font-normal">SPY-ზე მეტი $</th>
          <th className="text-right font-normal">SPY-ს აჯობა</th>
        </tr></thead>
        <tbody>
          <SumRow label="დახურული" s={S.closed} /><SumRow label="ღია" s={S.open} /><SumRow label="სულ" s={S.all} />
        </tbody>
      </table>

      {rows.length === 0 ? (
        <div className="text-sm text-slate-400">ჯერ ტრეიდი არ არის. დაამატე „+ ტრეიდი“ — ყოველი ტრეიდი ავტომატურად შედარდება SPY-ს იგივე დღეებში.</div>
      ) : (
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead><tr className="text-slate-400 text-xs border-b border-slate-700">
              {['ტიკერი', 'მხარე', 'შესვლა', 'ფასი', 'რაოდ.', 'გასვლა / ბოლო', 'ფასი', 'დღე', 'შედეგი', '$', 'SPY', 'SPY-ზე მეტი', 'რატომ', ''].map((h, i) => (
                <th key={i} className={`py-1 pr-3 font-normal ${i >= 3 && i <= 11 ? 'text-right' : 'text-left'}`}>{h}</th>
              ))}
            </tr></thead>
            <tbody>
              {sorted.map(t => edit === t.id ? (
                <tr key={t.id}><td colSpan={14}>
                  <TradeForm init={{ ...EMPTY, ...t, exit_date: t.exit_date || '', exit_price: t.exit_price ?? '' }}
                    onSave={x => run(call('PUT', `/api/tradelog/${t.id}`, x))} onCancel={() => setEdit(null)} />
                </td></tr>
              ) : (
                <tr key={t.id} className="border-b border-slate-800 hover:bg-slate-800/40">
                  <td className="py-1 pr-3 font-semibold text-slate-100">{t.ticker}</td>
                  <td className="pr-3 text-slate-300">{t.side}{t.open && <span className="text-sky-300"> · ღია</span>}</td>
                  <td className="pr-3 text-right text-slate-300 font-mono">{t.entry_date}</td>
                  <td className="pr-3 text-right font-mono text-slate-200">{num(t.entry_price)}</td>
                  <td className="pr-3 text-right font-mono text-slate-200">{t.shares}</td>
                  <td className="pr-3 text-right font-mono text-slate-300">{t.mark_date}</td>
                  <td className="pr-3 text-right font-mono text-slate-200">{num(t.mark_price)}</td>
                  <td className="pr-3 text-right font-mono text-slate-300">{t.days ?? '—'}</td>
                  <td className={`pr-3 text-right font-mono ${tone(t.ret_pct)}`}>{sg(t.ret_pct)}%</td>
                  <td className={`pr-3 text-right font-mono ${tone(t.pnl_usd)}`}>{usd(t.pnl_usd)}</td>
                  <td className={`pr-3 text-right font-mono ${tone(t.spy_pct)}`}>{sg(t.spy_pct)}%</td>
                  <td className={`pr-3 text-right font-mono font-bold ${tone(t.excess_pp)}`}>{sg(t.excess_pp)} პპ</td>
                  <td className="pr-3 text-slate-300 max-w-[220px] truncate" title={[t.setup, t.note].filter(Boolean).join(' · ')}>{[t.setup, t.note].filter(Boolean).join(' · ') || '—'}</td>
                  <td className="whitespace-nowrap">
                    <button onClick={() => setEdit(t.id)} className="text-slate-300 hover:text-white px-1" title="რედაქტირება / დახურვა">✎</button>
                    <button onClick={() => { if (window.confirm(`წავშალო ${t.ticker} ${t.entry_date}?`)) run(call('DELETE', `/api/tradelog/${t.id}`)) }}
                      className="text-slate-400 hover:text-red-300 px-1" title="წაშლა">✕</button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <div className="text-xs text-slate-400">
        ღია ტრეიდი ფასდება ბოლო დახურვის ფასით. SPY = დახურვის ფასი შესვლის დღეს → გასვლის დღეს (დივიდენდის გარეშე).
        ჩანაწერები ინახება მხოლოდ ამ კომპიუტერზე (backend/data/trade_journal.json) და git-ში არ მიდის.
      </div>
    </section>
  )
}

export default function VtJournalPanel() {
  return (
    <div className="p-4 space-y-8 text-slate-200 max-w-[1200px]">
      <VtSection />
      <div className="border-t border-slate-700" />
      <JournalSection />
    </div>
  )
}
