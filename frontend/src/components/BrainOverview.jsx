import { useEffect, useMemo, useState } from 'react'
import { api } from '../api'

// 🧠 Brain overview — the top of the Brain panel (user 2026-11-01: "now it is not clear what is happening").
// One read of /api/brain/overview: the routine's daily report files. Answers four questions in order:
// is the Brain healthy · how are the two paper books doing · what did it do today · what happens next.

const ST = {
  OK: { cls: 'bg-emerald-900/70 text-emerald-200 border-emerald-700', icon: '✅', label: 'all good' },
  WARN: { cls: 'bg-amber-900/60 text-amber-200 border-amber-700', icon: '⚠️', label: 'working, with warnings' },
  FAIL: { cls: 'bg-red-900/70 text-red-200 border-red-700', icon: '⛔', label: 'something is broken' },
}
const HB = { green: '🟢', amber: '🟡', yellow: '🟡', red: '🔴' }
const fmt$ = v => (v == null ? '—' : `$${Number(v).toLocaleString('en-US', { maximumFractionDigits: 0 })}`)
const sgn = v => (v == null ? '—' : `${v >= 0 ? '+' : ''}${Number(v).toFixed(2)}`)

function BookCard({ b, accent }) {
  if (!b) return null
  const up = (b.since_full_start ?? b.realized + b.unrealized) >= 0
  return (
    <div className={`rounded border ${accent} bg-slate-900/50 px-3 py-2 flex-1 min-w-[230px]`}>
      <div className="flex items-baseline justify-between">
        <span className="text-sm font-semibold text-slate-100">{b.book}</span>
        <span className={`text-lg font-bold font-mono ${b.equity >= 10000 ? 'text-emerald-300' : 'text-red-300'}`}>{fmt$(b.equity)}</span>
      </div>
      <div className="text-[11px] text-slate-400 mt-1 grid grid-cols-2 gap-x-3 gap-y-0.5">
        <span>since {b.full_start}: <b className={up ? 'text-emerald-300' : 'text-red-300'}>{sgn(b.since_full_start_pct)}%</b></span>
        <span>open now: <b className="text-slate-200">{b.open_positions}</b></span>
        <span>unrealized: <b className={b.unrealized >= 0 ? 'text-emerald-300' : 'text-red-300'}>{sgn(b.unrealized)}</b></span>
        <span>realized: <b className={b.realized >= 0 ? 'text-emerald-300' : 'text-red-300'}>{sgn(b.realized)}</b></span>
        <span>closed: <b className="text-slate-200">{b.closed_trades}</b>{b.win_rate != null && <> · win {b.win_rate}%</>}</span>
        <span>decisions today: <b className="text-slate-200">{b.decisions_today}</b></span>
        {b.spy_since_start_pct != null && <>
          <span title="SPY over the same days (close before the start → the session the books are marked at)">SPY same days: <b className="text-slate-300">{sgn(b.spy_since_start_pct)}%</b></span>
          <span>vs SPY: <b className={b.vs_spy_pp >= 0 ? 'text-emerald-300' : 'text-red-300'}>{sgn(b.vs_spy_pp)} pp</b></span>
        </>}
      </div>
    </div>
  )
}

// 📙 SHADOW (brain/shadow.py, user 2026-11-02): every candidate the Brain selected, no slot / cash limit, same entry + exit.
// $1,000 per trade, so the numbers are returns; read on DAYS (day mean), one mass-fire day can be hundreds of trades.
function Agg({ label, a, hint }) {
  if (!a) return null
  return (
    <tr className="border-t border-slate-800">
      <td className="py-0.5 pr-2 text-slate-300" title={hint}>{label}</td>
      <td className="text-right font-mono">{a.n ?? 0}</td>
      <td className="text-right font-mono">{a.days ?? '—'}</td>
      <td className={`text-right font-mono ${(a.day_mean ?? 0) >= 0 ? 'text-emerald-300' : 'text-red-300'}`}>{a.n ? sgn(a.day_mean) + '%' : '—'}</td>
      <td className="text-right font-mono">{a.n ? sgn(a.median) + '%' : '—'}</td>
      <td className="text-right font-mono">{a.n ? a.win + '%' : '—'}</td>
      <td className={`text-right font-mono ${(a.day_mean_vs_spy ?? 0) >= 0 ? 'text-emerald-300' : 'text-red-300'}`}>{a.day_mean_vs_spy == null ? '—' : sgn(a.day_mean_vs_spy) + ' pp'}</td>
    </tr>
  )
}

const STAGE_LBL = { held: '📘 held', allocated: '📘 alloc', skipped: '📘 alloc', ordered: '📘 alloc', not_allocated: 'no slot', gate: '⛔ vetoed' }

// the shadow book's own lists: open positions and waiting pullback orders, filterable by ticker / setup
function ShadowList({ s, onOpenChart }) {
  const [view, setView] = useState('open')
  const [q, setQ] = useState('')
  const [cls, setCls] = useState('all')
  const rows = (view === 'open' ? s.open_list : view === 'pending' ? s.pending_list : s.recent_closed) || []
  const qq = q.trim().toUpperCase()
  const shown = rows.filter(r => (cls === 'all' || r.cls === cls) &&
    (!qq || r.ticker?.includes(qq) || (r.edge_title || r.edge || '').toUpperCase().includes(qq)))
  const btn = (k, label) => (
    <button key={k} onClick={() => setView(k)}
      className={`px-2 py-0.5 rounded border text-[11px] ${view === k ? 'border-amber-600 bg-amber-900/40 text-amber-100' : 'border-slate-700 text-slate-400 hover:text-slate-200'}`}>{label}</button>
  )
  return (
    <div className="mt-3">
      <div className="flex items-center gap-2 flex-wrap">
        {btn('open', `ღია (${s.open})`)}{btn('pending', `ელოდება (${s.pending})`)}{btn('closed', `დახურული (${s.closed})`)}
        <select value={cls} onChange={e => setCls(e.target.value)} className="bg-slate-900 border border-slate-700 rounded text-[11px] text-slate-300 px-1 py-0.5">
          <option value="all">ყველა</option><option value="passed">✅ passed</option><option value="vetoed">⛔ vetoed</option>
        </select>
        <input value={q} onChange={e => setQ(e.target.value)} placeholder="ticker / setup"
          className="bg-slate-900 border border-slate-700 rounded text-[11px] text-slate-200 px-2 py-0.5 w-36" />
        <span className="text-[10px] text-slate-500">{shown.length} / {rows.length}</span>
      </div>
      <div className="max-h-[420px] overflow-auto mt-1 border border-slate-800 rounded">
        <table className="w-full text-[11px]">
          <thead className="sticky top-0 bg-slate-900 text-slate-500">
            {view === 'open' ? (
              <tr><th className="text-left px-2 font-normal">ticker</th><th className="text-left font-normal">setup</th><th className="text-left font-normal">stage</th>
                <th className="text-left font-normal">opened</th><th className="text-right font-normal">entry</th><th className="text-right font-normal">last</th>
                <th className="text-right font-normal">bars</th><th className="text-right px-2 font-normal">P&L %</th></tr>
            ) : view === 'pending' ? (
              <tr><th className="text-left px-2 font-normal">ticker</th><th className="text-left font-normal">setup</th><th className="text-left font-normal">stage</th>
                <th className="text-left font-normal">fire</th><th className="text-right font-normal" title="pullback order: buy on a dip under this level that closes green">dip under</th>
                <th className="text-right px-2 font-normal">rank</th></tr>
            ) : (
              <tr><th className="text-left px-2 font-normal">ticker</th><th className="text-left font-normal">setup</th><th className="text-left font-normal">stage</th>
                <th className="text-left font-normal">opened → closed</th><th className="text-left font-normal">exit</th><th className="text-right px-2 font-normal">ret %</th></tr>
            )}
          </thead>
          <tbody>
            {shown.slice(0, 600).map((r, i) => (
              <tr key={r.ticker + i} className="border-t border-slate-800 hover:bg-slate-800/40">
                <td className="px-2 py-0.5"><button className="font-bold text-sky-300 hover:underline" onClick={() => onOpenChart?.({ ticker: r.ticker, opened: r.opened, entry: r.entry })}>{r.ticker}</button>
                  {r.ls_pct != null && r.ls_pct <= 10 && <span className="ml-1 text-[10px] text-red-300" title={`🧩LS ${r.ls_pct} ≤ 10 — report-only (LS_VETO_V1)`}>🧩{r.ls_pct}</span>}</td>
                <td className="text-slate-300 truncate max-w-[180px]" title={r.edge}>{r.edge_title || r.edge}</td>
                <td className={r.cls === 'vetoed' ? 'text-red-300' : 'text-slate-400'}>{STAGE_LBL[r.stage] || r.stage}</td>
                {view === 'open' ? (<>
                  <td className="text-slate-400">{r.opened}</td><td className="text-right font-mono">{r.entry}</td>
                  <td className="text-right font-mono">{r.last ?? '—'}</td><td className="text-right font-mono">{r.bars_held ?? 0}</td>
                  <td className={`text-right px-2 font-mono ${(r.unrealized_pct ?? 0) >= 0 ? 'text-emerald-300' : 'text-red-300'}`}>{r.unrealized_pct == null ? '—' : sgn(r.unrealized_pct)}</td>
                </>) : view === 'pending' ? (<>
                  <td className="text-slate-400">{r.fire_date}</td><td className="text-right font-mono">{r.below}</td>
                  <td className="text-right px-2 font-mono text-slate-400">{r.rank ?? '—'}</td>
                </>) : (<>
                  <td className="text-slate-400">{r.opened} → {r.closed}</td><td className="text-slate-400">{r.reason}</td>
                  <td className={`text-right px-2 font-mono ${(r.ret_pct ?? 0) >= 0 ? 'text-emerald-300' : 'text-red-300'}`}>{sgn(r.ret_pct)}</td>
                </>)}
              </tr>
            ))}
            {!shown.length && <tr><td colSpan={8} className="px-2 py-2 text-slate-500">ცარიელია</td></tr>}
          </tbody>
        </table>
      </div>
    </div>
  )
}

// 📈 E1 paper book (2026-11-29, user ✅ "A da B orive gaakete"): every E1 earnings-reaction event as a 2.5 % paper position,
// max 40, Book exit; OVERLAY = idle capital in SPY, SLEEVE = idle in cash. backend/brain/e1book.py · forward E1_BOOK_FWD.
function E1Card({ e, onOpenChart }) {
  if (!e || e.error) return e?.error ? <div className="text-[11px] text-slate-500">📈 E1: {e.error}</div> : null
  const q = e.equity
  const tone = v => (v == null ? 'text-slate-300' : v >= 0 ? 'text-emerald-300' : 'text-red-300')
  const ev = e.latest_events || {}
  return (
    <div className="rounded border border-sky-900/60 bg-slate-900/50 px-3 py-2">
      <div className="flex items-baseline justify-between gap-2">
        <span className="text-sm font-semibold text-slate-100">📈 E1 ანგარიში <span className="text-[11px] font-normal text-slate-400">paper · {e.rules}</span></span>
        <span className="text-[11px] text-slate-400">{e.last_day ? `ბოლო დღე ${e.last_day}` : `იწყება ${e.start}`}</span>
      </div>
      {q ? (
        <div className="text-[12px] text-slate-300 mt-1 flex flex-wrap gap-x-5 gap-y-0.5">
          <span>{e.start}-დან: SPY-ში მომლოდინე <b className={tone(q.OVERLAY)}>{sgn(q.OVERLAY)}%</b></span>
          <span>ნაღდში მომლოდინე <b className={tone(q.SLEEVE)}>{sgn(q.SLEEVE)}%</b></span>
          <span>SPY <b className="text-slate-200">{sgn(q.SPY)}%</b></span>
          <span>ღია <b className="text-slate-200">{e.open?.length ?? 0}</b>/40</span>
          {e.closed_stats && <span>დახურული {e.closed_stats.n} · win {e.closed_stats.win_pct}% · საშ. {sgn(e.closed_stats.mean_ret)}% · მედ. {sgn(e.closed_stats.median_ret)}%</span>}
        </div>
      ) : <div className="text-[12px] text-slate-400 mt-1">ჯერ ჩანაწერი არ არის — პირველი შესვლა {e.start}-ის გახსნაზე.</div>}
      {ev.session && (
        <div className="text-[12px] text-slate-300 mt-1.5">
          <span className="text-slate-400">ბოლო E1 მოვლენები ({ev.session}, {ev.n}):</span>{' '}
          {(ev.tickers || []).slice(0, 30).map((x, i) => (
            <span key={x.ticker} className="mr-2"><Tick t={x.ticker} onOpenChart={onOpenChart} cls="text-[12px]" /><span className="text-slate-500 text-[11px]"> {x.ar}</span></span>
          ))}
        </div>
      )}
      <div className="text-[10px] text-slate-500 mt-1">{e.seal} · E1 = მოგების ანგარიშზე რეაქცია ≥ 2.95 ATR SPY-ზე მეტი · მარჯვენა კუდის ზღვარი (მედიანა უარყოფითი)</div>
    </div>
  )
}

// 🌡 SLOTS paper book (2026-12-14, user ✅ "ki, daamate mesame wigni"): 📘 STRICT's own trades with the vol-target slot limit
// (REGIME_EXPO_V1 R2). Excess positions are sold at the open, new fills are copied only while there is room. backend/brain/slotbook.py
// reads book.json and writes only book_slots.json — STRICT / FULL are not changed. Forward VOLTGT_FWD_V1 (2028-02-07) decides the rule.
function SlotCard({ b, onOpenChart }) {
  if (!b || b.error) return b?.error ? <div className="text-[11px] text-slate-500">🌡 SLOTS: {b.error}</div> : null
  if (!b.start) return (
    <div className="rounded border border-slate-700 bg-slate-900/50 px-3 py-2 text-[11px] text-slate-400">
      <span className="text-sm font-semibold text-slate-100">🌡 SLOTS</span> — STRICT-ის ვაჭრობები სლოტების ლიმიტით. პირველი ჩანაწერი მომდევნო paper loop-ზე.
    </div>
  )
  const tone = v => (v == null ? 'text-slate-300' : v >= 0 ? 'text-emerald-300' : 'text-red-300')
  const nl = b.next_limit
  const List = ({ rows, label, hint }) => !rows?.length ? null : (
    <div className="text-[12px] text-slate-300 mt-1" title={hint}>
      <span className="text-slate-400">{label}:</span>{' '}
      {rows.map((x, i) => (
        <span key={x.ticker + x.d + i} className="mr-3 whitespace-nowrap">
          <Tick t={x.ticker} onOpenChart={onOpenChart} cls="text-[12px]" />
          <span className="text-slate-500 text-[11px]"> {x.d.slice(5)} @ {x.px}</span>
          {x.after_pct != null && <span className={`text-[11px] ${tone(-x.after_pct)}`}> → STRICT-ში მას შემდეგ {sgn(x.after_pct)}%{x.still_open ? ' (ღია)' : ''}</span>}
        </span>
      ))}
    </div>
  )
  return (
    <div className="rounded border border-slate-700 bg-slate-900/50 px-3 py-2">
      <div className="flex items-baseline justify-between gap-2 flex-wrap">
        <span className="text-sm font-semibold text-slate-100">🌡 SLOTS <span className="text-[11px] font-normal text-slate-400">paper · STRICT-ის ვაჭრობები სლოტების ლიმიტით (SPY-ის ვოლატილობის მიხედვით)</span></span>
        <span className="text-[11px] text-slate-400">{b.start}-დან · ბოლო დღე {b.last_day}</span>
      </div>
      <div className="text-[12px] text-slate-300 mt-1 flex flex-wrap gap-x-5 gap-y-0.5">
        <span>ეს წიგნი <b className={tone(b.ret_pct)}>{sgn(b.ret_pct)}%</b></span>
        <span>STRICT <b className={tone(b.strict_ret_pct)}>{sgn(b.strict_ret_pct)}%</b></span>
        <span title="ეს წიგნი − STRICT, დაწყებიდან. + ნიშნავს, რომ ლიმიტმა დაეხმარა.">სხვაობა <b className={tone(b.diff_pp)}>{sgn(b.diff_pp)} pp</b> <span className="text-slate-500">(${b.diff_dollars})</span></span>
        {b.spy_ret_pct != null && <span>SPY <b className="text-slate-200">{sgn(b.spy_ret_pct)}%</b></span>}
        <span>ღია <b className="text-slate-200">{b.n_open}</b>{b.last_limit != null && <> / ლიმიტი {b.last_limit}</>}</span>
        <span>ლიმიტმა გაყიდა <b className="text-slate-200">{b.n_trimmed}</b> · გამოტოვა <b className="text-slate-200">{b.n_skipped}</b></span>
      </div>
      {nl && (
        <div className="text-[12px] text-slate-300 mt-1">
          მომდევნო სესიის ლიმიტი: <b className={nl.slots < 10 ? 'text-amber-300' : 'text-slate-200'}>{nl.slots}</b> / 10
          <span className="text-slate-500"> (SPY 20-დღიანი ვოლატილობა {(nl.rv20 * 100).toFixed(1)} % · {nl.as_of})</span>
          {b.n_open > nl.slots && <span className="text-amber-300/90"> — გახსნაზე გაიყიდება {b.n_open - nl.slots} პოზიცია</span>}
        </div>
      )}
      {b.open?.length > 0 && (
        <div className="text-[12px] text-slate-300 mt-1">
          <span className="text-slate-400">ღია:</span>{' '}
          {b.open.map(x => (
            <span key={x.ticker} className="mr-2 whitespace-nowrap"><Tick t={x.ticker} onOpenChart={onOpenChart} cls="text-[12px]" /><span className={`text-[11px] ${tone(x.ret_pct)}`}> {sgn(x.ret_pct)}%</span></span>
          ))}
        </div>
      )}
      <List rows={b.trimmed} label="ლიმიტმა გაყიდა" hint="რა გააკეთა ამ პოზიციამ STRICT-ში გაყიდვის შემდეგ. მწვანე = ლიმიტმა ზარალი აგვაცილა, წითელი = მოგება გამოვტოვეთ." />
      <List rows={b.skipped} label="ლიმიტმა გამოტოვა" hint="რა გააკეთა ამ პოზიციამ STRICT-ში შესვლის შემდეგ. მწვანე = ლიმიტმა ზარალი აგვაცილა, წითელი = მოგება გამოვტოვეთ." />
      <div className="text-[10px] text-slate-500 mt-1">
        ლიმიტი = 10 × (16 % / SPY-ის 20-დღიანი ვოლატილობა), 3-დან 10-მდე. 2004-21-ზე ვარდნა შეამცირა (2008: −51 → −23 %), 2022-26-ზე უარესი იყო. STRICT და FULL არ იცვლება · {b.study} · forward {b.forward}
      </div>
    </div>
  )
}

function ShadowCard({ s, onOpenChart }) {
  if (!s || !s.start) return (
    <div className="rounded border border-amber-800 bg-slate-900/50 px-3 py-2 text-[11px] text-slate-400">
      <span className="text-sm font-semibold text-slate-100">📙 SHADOW</span> — ყველა კანდიდატი, სლოტების და ფულის ლიმიტის გარეშე.
      პირველი ჩანაწერი 18:35-ის paper loop-ზე.
    </div>
  )
  const st = s.by_stage || {}, bc = s.by_class || {}
  return (
    <div className="rounded border border-amber-800 bg-slate-900/50 px-3 py-2">
      <div className="flex items-baseline justify-between flex-wrap gap-2">
        <span className="text-sm font-semibold text-slate-100">📙 SHADOW · ყველა არჩეული, ლიმიტის გარეშე</span>
        <span className="text-[11px] text-slate-400">since {s.start} · last run {s.last_run} · $1,000 / trade</span>
      </div>
      <div className="text-[11px] text-slate-400 mt-1 flex gap-4 flex-wrap">
        <span>open: <b className="text-slate-200">{s.open}</b>{s.open_unrealized_mean != null && <> (avg {sgn(s.open_unrealized_mean)}%{s.open_vs_spy_mean != null && <>, vs SPY {sgn(s.open_vs_spy_mean)} pp</>})</>}</span>
        <span>orders waiting: <b className="text-slate-200">{s.pending}</b></span>
        <span>closed: <b className="text-slate-200">{s.closed}</b></span>
        <span>never filled: <b className="text-slate-200">{s.expired}</b></span>
        <span>fill rate: passed {s.fill_rate?.passed ?? '—'}% · vetoed {s.fill_rate?.vetoed ?? '—'}%</span>
      </div>
      {/* 🪓 right-edge censoring (2026-11-29, user ✅): until the 60-bar time stop has run, only −15 % stops can close, so the
          closed table below is a stop-out sample. by_class_mtm = every FILLED trade (closed at its result, open marked to the last close). */}
      {s.by_class_mtm && (
        <table className="w-full text-[11px] mt-2">
          <thead><tr className="text-slate-500">
            <th className="text-left font-normal" title="closed trades at their result + open trades marked to the last close">all filled trades (open marked)</th><th className="text-right font-normal">n</th>
            <th className="text-right font-normal">days</th><th className="text-right font-normal" title="mean of each fire day's mean return">day mean</th>
            <th className="text-right font-normal">median</th><th className="text-right font-normal">win</th>
            <th className="text-right font-normal" title="day mean net of SPY over each trade's own days">vs SPY</th>
          </tr></thead>
          <tbody>
            <Agg label="✅ passed the gates" a={s.by_class_mtm.passed} />
            <Agg label="⛔ vetoed by a gate (control)" a={s.by_class_mtm.vetoed} />
          </tbody>
        </table>
      )}
      {s.censoring?.closed_stopouts_pct != null && (
        <div className="text-[10px] text-amber-300/80 mt-1">
          დახურულებიდან {s.censoring.closed_stopouts_pct}% არის −15 % stop — 60 ბარამდე მხოლოდ stop-ებს შეუძლიათ დახურვა, ამიტომ ქვედა ცხრილი ჯერ შედეგს არ აჩვენებს; წაიკითხეთ ზედა (ღიაც შედის).
        </div>
      )}
      <table className="w-full text-[11px] mt-2">
        <thead><tr className="text-slate-500">
          <th className="text-left font-normal">closed trades</th><th className="text-right font-normal">n</th>
          <th className="text-right font-normal">days</th><th className="text-right font-normal" title="mean of each fire day's mean return">day mean</th>
          <th className="text-right font-normal">median</th><th className="text-right font-normal">win</th>
          <th className="text-right font-normal" title="day mean net of SPY over each trade's own days">vs SPY</th>
        </tr></thead>
        <tbody>
          <Agg label="✅ passed the gates (all)" a={bc.passed} />
          <Agg label="  · 📘 STRICT allocated" a={st['STRICT allocated']} />
          <Agg label="  · no slot (not allocated)" a={st['not allocated (no slot)']} />
          <Agg label="  · already held in 📘 STRICT" a={st['already held in STRICT']} />
          <Agg label="  · 🧩LS ≤ 10 (report-only)" a={s.ls_flag?.passed?.['LS<=10']} hint={s.ls_flag?.rule} />
          <Agg label="  · 🧩LS > 10" a={s.ls_flag?.passed?.['LS>10']} hint={s.ls_flag?.rule} />
          <Agg label="⛔ vetoed by a gate (control)" a={bc.vetoed} hint="same entry and exit on fires a gate rejected — do the gates remove the losers?" />
          {Object.entries(s.by_rank_fifth || {}).map(([k, a]) => <Agg key={k} label={`  rank ${k} of the day`} a={a} />)}
        </tbody>
      </table>
      {s.ls_flag && (
        <div className="text-[10px] text-slate-400 mt-1" title={s.ls_flag.rule}>
          🧩 LS ≤ 10 (report-only, LS_VETO_V1): ღია <b className="text-slate-200">{s.ls_flag.open_flagged ?? 0}</b>
          {' · '}ელოდება <b className="text-slate-200">{s.ls_flag.pending_flagged ?? 0}</b>
          {s.ls_flag.passed_paired_le_minus_gt?.days ? <> · იგივე დღეებზე ≤10 − &gt;10: <b className="text-slate-200">{sgn(s.ls_flag.passed_paired_le_minus_gt.mean)} pp</b> ({s.ls_flag.passed_paired_le_minus_gt.days} დღე)</> : null}
          <span className="text-slate-500"> · veto არ ხდება</span>
        </div>
      )}
      {s.closed < 200 && <div className="text-[10px] text-slate-500 mt-1">ჯერ ცოტაა — დასკვნა მხოლოდ რამდენიმე თვის DAYS-ზე.</div>}
      {s.monitor && !s.monitor.error && (
        <div className="text-[10px] text-slate-400 mt-1" title={Object.values(s.monitor.rules || {}).join('\n')}>
          🔁 Loop closer წესები — gate-ები: <b className="text-slate-200">{s.monitor.gates_all?.days ?? 0}/40</b> დღე
          {' · '}რეიტინგი: <b className="text-slate-200">{s.monitor.rank?.days ?? 0}/40</b>
          {' · '}სეტაპები: <b className="text-slate-200">{s.monitor.setups_max_days ?? 0}/30</b>
          {(s.monitor.gates_fired?.length || s.monitor.setups_fired?.length || s.monitor.rank?.fires || s.monitor.gates_all?.fires)
            ? <span className="text-amber-300"> · ⚠️ წინადადება მზადაა — 🏠 მთავარი</span>
            : <span className="text-slate-500"> · ჯერ ჩუმად</span>}
        </div>
      )}
      <ShadowList s={s} onOpenChart={onOpenChart} />
    </div>
  )
}

// mark-to-market equity of both books from history.json (one point per report day)
function BooksChart({ history, vtWeight, lvWeight }) {
  const h = (history || []).filter(r => r.equity != null)
  if (h.length < 2) return null
  const W = 640, H = 110, P = 8
  const vals = h.flatMap(r => [r.equity, r.equity_full, r.equity_spy, r.equity_vt, r.equity_lv].filter(v => v != null)).concat([10000])
  const lo = Math.min(...vals), hi = Math.max(...vals), span = (hi - lo) || 1
  const x = i => P + i * (W - 2 * P) / Math.max(1, h.length - 1)
  const y = v => H - P - (v - lo) * (H - 2 * P) / span
  const line = key => h.map((r, i) => r[key] == null ? null : `${x(i)},${y(r[key])}`).filter(Boolean).join(' ')
  return (
    <div className="rounded border border-slate-800 bg-slate-900/40 px-3 py-2">
      <div className="flex gap-4 text-[11px] text-slate-400 mb-1">
        <span className="font-semibold text-slate-300">📈 Equity, marked to market</span>
        <span><span className="inline-block w-3 h-0.5 bg-sky-400 align-middle mr-1" />📘 STRICT</span>
        <span><span className="inline-block w-3 h-0.5 bg-emerald-400 align-middle mr-1" />📗 FULL</span>
        <span title="SPY as $10,000 on the FULL start day — the yardstick"><span className="inline-block w-3 h-0.5 bg-slate-400 align-middle mr-1" />SPY</span>
        {h.some(r => r.equity_vt != null) && <span title={`📏 მართული SPY (VOLTGT_SPY_V1): წილი = min(1, 16 % / 20-დღის ვოლატილობა), დანარჩენი ნაღდში. ვარდნა ~14 pp-ით ნაკლები (2004-21). ეს არის ბაზისი, რომელსაც ანგარიშმა უნდა აჯობოს.${vtWeight != null ? ` დღევანდელი წილი ${Math.round(vtWeight * 100)} %.` : ''}`}><span className="inline-block w-3 h-0.5 bg-amber-400 align-middle mr-1" />📏 მართული SPY{vtWeight != null && <span className="text-slate-500"> ({Math.round(vtWeight * 100)}%)</span>}</span>}
        {h.some(r => r.equity_lv != null) && <span title={`⚖️ მართული SPY ბერკეტით (LEVER_VT_V1 H1, WEAK): წილი = min(1.5, 16 % / 20-დღის ვოლატილობა); 100 %-ს ზემოთ ნაწილი იხდის T-bill + 1 %-ს. 2004-21-ში ≈ SPY-ის შემოსავალი (+1.5 / +0.2 %/წელი) თითქმის ნახევარი ვარდნით (−37 vs −55, −19 vs −34). ჩვენებისთვის; forward ტესტი LEVER_VT_FWD_V1.${lvWeight != null ? ` დღევანდელი წილი ${Math.round(lvWeight * 100)} %.` : ''}`}><span className="inline-block w-3 h-0.5 bg-violet-400 align-middle mr-1" />⚖️ ბერკეტით{lvWeight != null && <span className="text-slate-500"> ({Math.round(lvWeight * 100)}%)</span>}</span>}
        <span className="text-slate-500">{h[0].date} → {h[h.length - 1].date}</span>
      </div>
      <svg viewBox={`0 0 ${W} ${H}`} className="w-full" style={{ maxHeight: 110 }}>
        <line x1={P} x2={W - P} y1={y(10000)} y2={y(10000)} stroke="#475569" strokeDasharray="4 3" strokeWidth="1" />
        <text x={W - P - 2} y={y(10000) - 3} textAnchor="end" fontSize="9" fill="#64748b">$10k</text>
        <polyline points={line('equity_spy')} fill="none" stroke="#94a3b8" strokeWidth="1.4" strokeDasharray="5 3" />
        <polyline points={line('equity_vt')} fill="none" stroke="#fbbf24" strokeWidth="1.4" strokeDasharray="2 3" />
        <polyline points={line('equity_lv')} fill="none" stroke="#a78bfa" strokeWidth="1.4" strokeDasharray="6 2 1 2" />
        <polyline points={line('equity')} fill="none" stroke="#38bdf8" strokeWidth="1.8" />
        <polyline points={line('equity_full')} fill="none" stroke="#34d399" strokeWidth="1.8" />
        {h.map((r, i) => (
          <g key={i}>
            <circle cx={x(i)} cy={y(r.equity)} r="2.4" fill="#38bdf8"><title>{`${r.date} · STRICT ${fmt$(r.equity)} · open ${r.open_positions}`}</title></circle>
            {r.equity_full != null && <circle cx={x(i)} cy={y(r.equity_full)} r="2.4" fill="#34d399"><title>{`${r.date} · FULL ${fmt$(r.equity_full)}`}</title></circle>}
            {r.equity_spy != null && <circle cx={x(i)} cy={y(r.equity_spy)} r="1.8" fill="#94a3b8"><title>{`${r.date} · SPY as ${fmt$(r.equity_spy)}`}</title></circle>}
            {r.equity_vt != null && <circle cx={x(i)} cy={y(r.equity_vt)} r="1.6" fill="#fbbf24"><title>{`${r.date} · 📏 managed SPY as ${fmt$(r.equity_vt)}`}</title></circle>}
            {r.equity_lv != null && <circle cx={x(i)} cy={y(r.equity_lv)} r="1.6" fill="#a78bfa"><title>{`${r.date} · ⚖️ managed SPY 150 % cap as ${fmt$(r.equity_lv)}`}</title></circle>}
          </g>
        ))}
      </svg>
    </div>
  )
}

function Schedule({ schedule }) {
  const now = new Date()
  const hm = now.getHours() * 60 + now.getMinutes()
  const wd = now.getDay()                       // 0 Sun … 6 Sat — the books act Mon-Fri
  const toMin = s => { const [a, b] = s.split(':').map(Number); return a * 60 + b }
  const next = (wd >= 1 && wd <= 5) ? (schedule || []).find(s => toMin(s.at) > hm) : null
  return (
    <div className="rounded border border-slate-800 bg-slate-900/40 px-3 py-2">
      <div className="text-[11px] font-semibold text-slate-300 mb-1">🗓 Daily cycle (Tbilisi time, Mon-Fri)</div>
      <div className="space-y-0.5">
        {(schedule || []).map(s => {
          const done = wd >= 1 && wd <= 5 && toMin(s.at) <= hm
          const isNext = next && next.at === s.at
          return (
            <div key={s.at} className={`text-[11px] flex gap-2 ${isNext ? 'text-sky-300' : done ? 'text-slate-500' : 'text-slate-400'}`}>
              <span className="font-mono w-10">{s.at}</span>
              <span className="w-4">{isNext ? '▶' : done ? '✓' : '·'}</span>
              <span>{s.what}</span>
            </div>
          )
        })}
        {!(wd >= 1 && wd <= 5) && <div className="text-[11px] text-slate-500 mt-1">weekend — the books do not trade; next cycle Monday.</div>}
      </div>
    </div>
  )
}



const CONF = {
  confirmed: { cls: 'bg-emerald-900 text-emerald-200', label: '✅ confirmed' },
  estimate: { cls: 'bg-amber-900/80 text-amber-200', label: '🟡 estimate' },
  unknown: { cls: 'bg-slate-700 text-slate-300', label: '⚪ unknown' },
}

// 🎯 the answer system (brain/answers.py): every answer has a confidence + sources; checkable ones are scored later
function Answers({ ov }) {
  const q = ov?.answer_quality || {}
  const a = q.answers || {}
  const bt = q.catalyst_backtest || {}
  const live = q.catalyst_live || {}
  const fd = q.full_decisions || {}
  const h5 = fd.horizons?.['5d'], h20 = fd.horizons?.['20d']
  const fmt = c => (c && c.n ? `${c.mean_pct >= 0 ? '+' : ''}${c.mean_pct}% (n ${c.n}, ${c.days} d)` : '—')
  const Hrow = ({ name, h }) => h ? (
    <div className="text-[11px] text-slate-400">
      <b className="text-slate-300">{name}</b> matured {h.matured} · pending {h.pending} ·
      take {fmt(h.take)} · skip {fmt(h.skip)}
      {h.take_minus_skip_pp != null && <> · <b className={h.take_minus_skip_pp >= 0 ? 'text-emerald-300' : 'text-red-300'}>take − skip {h.take_minus_skip_pp >= 0 ? '+' : ''}{h.take_minus_skip_pp} pp</b></>}
      {h.full_took_strict_did_not?.n > 0 && <> · FULL-only takes {fmt(h.full_took_strict_did_not)}</>}
      {h.full_skipped_strict_took?.n > 0 && <> · skipped STRICT's {fmt(h.full_skipped_strict_took)}</>}
    </div>
  ) : null
  return (
    <div className="rounded border border-slate-800 bg-slate-900/40 px-3 py-2">
      <div className="flex items-center gap-3 flex-wrap mb-1">
        <span className="text-[11px] font-semibold text-slate-300">🎯 Answers — how accurate the Brain's own answers are</span>
        <span className="text-[11px] text-slate-400">{a.total ?? 0} answered · ✅ {a.by_confidence?.confirmed ?? 0} · 🟡 {a.by_confidence?.estimate ?? 0} · ⚪ {a.by_confidence?.unknown ?? 0}{a.untagged_legacy ? ` · ${a.untagged_legacy} legacy (no evidence)` : ''} · open {ov?.open_questions ?? '—'}</span>
        <span className="text-[10px] text-slate-500">scored {q.built || '—'}</span>
      </div>
      <div className="grid md:grid-cols-2 gap-x-4 gap-y-1">
        <div>
          <div className="text-[11px] text-slate-300 font-semibold">📅 Next-report date</div>
          {bt.sec_yoy364 && <div className="text-[11px] text-slate-400">backtest {bt.since}+: <b className="text-slate-200">same quarter last year + 364 d</b> — median error {bt.sec_yoy364.median_err_d} d, <b className="text-emerald-300">{bt.sec_yoy364.within_7d_pct}% within 7 d</b> (n {bt.sec_yoy364.n?.toLocaleString()}); fallback +91 d: {bt.sec_cadence91?.within_7d_pct}%</div>}
          <div className="text-[11px] text-slate-400">live ledger: {live.predictions ?? 0} predictions · scored {live.scored ?? 0} · pending {live.pending ?? 0}{live.missed ? ` · missed ${live.missed}` : ''}
            {Object.entries(live.by_resolver || {}).map(([k, v]) => <span key={k}> · {k}: median {v.median_err_d} d, {v.within_7d_pct}% ≤7 d (n {v.n})</span>)}</div>
        </div>
        <div>
          <div className="text-[11px] text-slate-300 font-semibold">📗 FULL take / skip — what happened next</div>
          {fd.error ? <div className="text-[11px] text-red-300">{fd.error}</div> : <>
            <div className="text-[11px] text-slate-500">{fd.decisions ?? 0} decisions on {fd.days ?? 0} days · return from next open, raw %</div>
            <Hrow name="5 d" h={h5} /><Hrow name="20 d" h={h20} />
            {(fd.days ?? 0) < 20 && <div className="text-[10px] text-slate-500">&lt; 20 decision-days = anecdote, not a verdict</div>}
          </>}
        </div>
      </div>
      {(ov?.answers || []).length > 0 && (
        <details className="mt-1">
          <summary className="cursor-pointer text-[11px] text-slate-400">latest answers ({ov.answers.length}) — with their evidence</summary>
          <div className="mt-1 space-y-1">
            {ov.answers.map(r => (
              <div key={r.id} className="text-[11px] leading-snug" title={(r.sources || []).map(x => `${x.name}: ${x.ref}`).join('\n')}>
                <span className={`px-1 rounded mr-1 ${(CONF[r.confidence] || { cls: 'bg-slate-800 text-slate-500' }).cls}`}>{(CONF[r.confidence] || { label: 'legacy' }).label}</span>
                <b className="text-sky-300 mr-1">{r.ticker || r.kind}</b>
                <span className="text-slate-500 mr-1">{r.kind}{r.resolver ? ` · ${r.resolver}` : ''} · {r.answered_by} {r.answered_at?.slice(5)}</span>
                <span className="text-slate-300">{r.answer}</span>
              </div>
            ))}
          </div>
        </details>
      )}
      {(ov?.open_list || []).length > 0 && (
        <div className="mt-1 text-[11px] text-amber-300">open: {ov.open_list.map(r => `${r.ticker || ''} ${r.kind}`).join(' · ')}</div>
      )}
    </div>
  )
}

function Proposals({ ov, onChanged, bare }) {
  const P = ov?.proposals || {}
  const open = P.open || [], ovr = Object.entries(P.overrides || {})
  const [busy, setBusy] = useState(null)
  const decide = (id, approve) => {
    setBusy(id)
    api.brainDecideProposal(id, approve).then(() => onChanged?.()).finally(() => setBusy(null))
  }
  if (!open.length && (!ovr.length || bare)) return null
  return (
    <div className={bare ? '' : 'rounded border border-sky-800/70 bg-sky-950/20 px-3 py-2'}>
      {!bare && <div className="text-[11px] font-semibold text-sky-300 mb-1">🔁 წინადადებები — მონიტორებმა დაინახეს, გადაწყვეტილება შენია</div>}
      {open.map(p => (
        <div key={p.id} className="py-1.5 border-t border-sky-900/40 first:border-t-0">
          <div className="text-[13px] text-slate-100">{p.ka}</div>
          <div className="text-[11px] text-slate-500 mt-0.5">{p.evidence}</div>
          <div className="mt-1 flex gap-2">
            <button disabled={busy === p.id} onClick={() => decide(p.id, true)} className="px-2 py-0.5 rounded bg-emerald-800 hover:bg-emerald-700 text-emerald-100 text-[11px]">✅ დამტკიცება</button>
            <button disabled={busy === p.id} onClick={() => decide(p.id, false)} className="px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-slate-300 text-[11px]">✖ უარი</button>
            <span className="text-[10px] text-slate-500 self-center">{p.source} · {p.created}</span>
          </div>
        </div>
      ))}
      {!bare && ovr.length > 0 && <div className="text-[11px] text-slate-400 mt-1">მოქმედი ცვლილებები: {ovr.map(([k, v]) => `${k} ×${v.mult}`).join(' · ')}</div>}
    </div>
  )
}

function Weekly({ ov }) {
  if (!ov?.weekly_review) return null
  return (
    <details className="rounded border border-slate-800 bg-slate-900/40 px-3 py-2">
      <summary className="cursor-pointer text-[11px] font-semibold text-slate-300">📰 კვირის მიმოხილვა <span className="font-normal text-slate-500">· {ov.weekly_review_at}</span></summary>
      <div className="mt-2 text-[13px] text-slate-300 whitespace-pre-wrap leading-relaxed">{ov.weekly_review}</div>
    </details>
  )
}

// ── the page, by priority (user 2026-11-01: "what is the main goal when I open it — what should I see first") ──
// 🏠 home answers four questions in order: does anything need ME · how am I doing · what happened · what do I hold.
// Everything else lives in the other tabs (📈 results · 🩺 health · 🛠 engine), rendered by BrainPanel.
function useDerived(ov) {
  return useMemo(() => {
    const DRIFT = 'Setup drift'
    const sysChecks = (ov?.health || []).filter(h => h.check !== DRIFT)
    const sysStatus = sysChecks.some(h => h.status === 'FAIL') ? 'FAIL' : sysChecks.some(h => h.status === 'WARN') ? 'WARN' : 'OK'
    const strict = (ov?.compare || []).find(b => b.book?.includes('STRICT')) || {}
    const full = (ov?.compare || []).find(b => b.book?.includes('FULL')) || {}
    const hist = (ov?.history || []).filter(h => h.equity != null)
    const d1 = hist.length > 1 ? hist[hist.length - 1].equity - hist[hist.length - 2].equity : null
    const d1f = hist.length > 1 && hist[hist.length - 2].equity_full != null ? hist[hist.length - 1].equity_full - hist[hist.length - 2].equity_full : null
    const pos = [
      ...(ov?.positions || []).filter(p => p.ticker !== '—').map(p => ({ ...p, book: '📘' })),
      ...(ov?.positions_full || []).map(p => ({ ...p, book: '📗' })),
    ].sort((a, b) => (b.unrealized_pct ?? -99) - (a.unrealized_pct ?? -99))
    const asOf = ov?.today?.as_of
    const fullNew = asOf ? (ov?.positions_full || []).filter(p => p.opened === asOf).map(p => ({ ...p, book: 'FULL', setup: p.edge,
      value: p.shares && p.entry ? p.shares * p.entry : null })) : []
    return { sysChecks, sysStatus, strict, full, d1, d1f, pos, fullNew, broken: (ov?.drift || []).filter(r => r.status_code === 'broken') }
  }, [ov])
}

function NeedsYou({ ov, dv, onChanged, onAutoAnswer, answering }) {
  const props = ov?.proposals?.open || []
  const bad = dv.sysChecks.filter(h => h.status !== 'OK')
  const q = ov?.open_questions || 0
  const n = props.length + bad.length + (q > 0 ? 1 : 0) + dv.broken.length
  if (!n) return null                                     // the 🏠 header chip says "nothing needed"
  return (
    <div className="rounded-lg border border-amber-600 bg-amber-950/30 px-4 py-3 space-y-2">
      <div className="text-sm font-semibold text-amber-200">🔔 შენგან საჭიროა — {n}</div>
      <Proposals ov={ov} onChanged={onChanged} bare />
      {dv.broken.map(r => <div key={r.setup} className="text-[13px] text-red-200">🔴 {r.title} გაფუჭდა — {r.reason}</div>)}
      {bad.map(h => (
        <div key={h.check} className="text-[13px]"><span className={h.status === 'FAIL' ? 'text-red-300' : 'text-amber-300'}>{h.status === 'FAIL' ? '⛔' : '⚠️'} {h.check}</span>
          <span className="text-slate-400"> — {h.detail}</span></div>
      ))}
      {q > 0 && (
        <div className="text-[13px] text-amber-200">❓ {q} ღია კითხვა
          <button onClick={onAutoAnswer} disabled={answering} className="ml-2 bg-amber-800 hover:bg-amber-700 rounded px-2 py-0.5 text-[11px] text-amber-100">{answering ? '…' : 'უპასუხე ახლა'}</button></div>
      )}
    </div>
  )
}

function Kpi({ label, value, sub, tone }) {
  return (
    <div className="rounded-lg border border-slate-800 bg-slate-900/60 px-4 py-3">
      <div className="text-[11px] text-slate-400">{label}</div>
      <div className={`text-2xl font-bold font-mono mt-0.5 ${tone || 'text-slate-100'}`}>{value}</div>
      <div className="text-[11px] text-slate-500 mt-0.5">{sub}</div>
    </div>
  )
}

function KpiRow({ ov, dv }) {
  const { strict, full, d1, d1f } = dv
  const now = new Date(), hm = now.getHours() * 60 + now.getMinutes(), wk = now.getDay() >= 1 && now.getDay() <= 5
  const toMin = s => { const [a, b] = s.split(':').map(Number); return a * 60 + b }
  const nxt = wk ? (ov?.schedule || []).find(s => toMin(s.at) > hm) : null
  const pct = v => (v == null ? '—' : `${v >= 0 ? '+' : ''}${Number(v).toFixed(2)}%`)
  const usd = v => (v == null ? '' : `${v >= 0 ? '+' : '−'}$${Math.abs(Math.round(v))}`)
  return (
    <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
      <Kpi label="📘 STRICT (წესები)" value={fmt$(strict.equity)} tone={strict.equity >= 10000 ? 'text-emerald-300' : 'text-red-300'}
        sub={<>10-26-დან {pct(strict.since_full_start_pct)} · ბოლო დღე {usd(d1) || "—"}</>} />
      <Kpi label="📗 FULL (Claude)" value={fmt$(full.equity)} tone={full.equity >= 10000 ? 'text-emerald-300' : 'text-red-300'}
        sub={<>10-26-დან {pct(full.since_full_start_pct)} · ბოლო დღე {usd(d1f) || "—"}</>} />
      <Kpi label="ღია პოზიციები" value={`${strict.open_positions ?? '—'}/10`} sub={<>📗 FULL: {full.open_positions ?? '—'} · დახურული {(strict.closed_trades ?? 0) + (full.closed_trades ?? 0)}</>} />
      <Kpi label="შემდეგი ნაბიჯი" value={nxt ? nxt.at : wk ? 'ხვალ' : 'ორშაბათი'} sub={nxt ? nxt.what : `${ov?.schedule?.[0]?.at || '02:30'} მონაცემები → ${ov?.schedule?.[3]?.at || '18:35'} გადაწყვეტილება`} />
    </div>
  )
}

// ── 🏠 today (user 2026-11-04: "nothing is clear — what did it buy today, what did it sell today") ──
// One read of ov.today (main._brain_today): the LAST paper-loop run's own replies, joined to the books.
const WD = ['კვირა', 'ორშაბათი', 'სამშაბათი', 'ოთხშაბათი', 'ხუთშაბათი', 'პარასკევი', 'შაბათი']
const MO = ['იანვარი', 'თებერვალი', 'მარტი', 'აპრილი', 'მაისი', 'ივნისი', 'ივლისი', 'აგვისტო', 'სექტემბერი', 'ოქტომბერი', 'ნოემბერი', 'დეკემბერი']
const kaDay = (s, wd = true) => {
  if (!s) return '—'
  const d = new Date(s.slice(0, 10) + 'T12:00:00')
  return `${wd ? WD[d.getDay()] + ', ' : ''}${d.getDate()} ${MO[d.getMonth()]}`
}
const money = v => (v == null ? '—' : `$${Number(v).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`)
const pnl$ = v => (v == null ? '—' : `${v >= 0 ? '+' : '−'}$${Math.abs(Number(v)).toFixed(2)}`)
const tone = v => ((v ?? 0) >= 0 ? 'text-emerald-300' : 'text-red-300')
const EXIT_KA = r => {
  const s = String(r || '').toLowerCase()
  if (s.includes('stop') && !s.includes('trail')) return '🛑 სტოპი'
  if (s.includes('trail')) return '📉 trailing სტოპი'
  if (s.includes('time') || s.includes('bar')) return '⏱ ვადა ამოიწურა'
  if (s.includes('target')) return '🎯 მიზანი'
  return r || '—'
}
const WHY_KA = w => {
  const s = String(w || '')
  if (s.includes('no dip-and-reclaim')) return 'ფასი 5 დღეში დონემდე არ ჩამოვიდა და არ აღდგა — ორდერი გაუქმდა'
  if (s.includes('plan invalidated')) return 'ფასი სტოპის ქვემოთ დაიხურა — გეგმა გაუქმდა'
  return s
}

function Tick({ t, onOpenChart, extra, cls = 'text-base' }) {
  return <button className={`font-bold text-sky-300 hover:underline ${cls}`} title="ჩარტი" onClick={() => onOpenChart?.({ ticker: t, ...extra })}>{t}</button>
}

function Stat({ icon, n, label, cls }) {
  return (
    <div className={`rounded-lg border px-3 py-2 ${cls}`}>
      <div className="text-2xl font-bold font-mono leading-none">{n}</div>
      <div className="text-[12px] mt-1">{icon} {label}</div>
    </div>
  )
}

function TodayHeader({ ov, dv }) {
  const t = ov?.today || {}
  const bought = [...(t.bought || []), ...dv.fullNew]
  const sold = t.sold || []
  const wait = [...(t.placed || []), ...(t.waiting || [])]
  const no = [...(t.expired || []), ...(t.skipped || [])]
  const needs = (ov?.proposals?.open || []).length + dv.sysChecks.filter(h => h.status !== 'OK').length + (ov?.open_questions > 0 ? 1 : 0) + dv.broken.length
  const list = xs => xs.map(x => x.ticker).join(', ')
  const story = [
    bought.length ? `იყიდა ${list(bought)}.` : 'არაფერი უყიდია.',
    sold.length ? `გაყიდა ${list(sold)}.` : 'არაფერი გაუყიდია.',
    wait.length ? `${wait.length} ორდერი ელოდება ფასის ჩამოსვლას (${list(wait)}).` : '',
    no.length ? `${no.length} კანდიდატი არ იყიდა.` : '',
  ].filter(Boolean).join(' ')
  return (
    <div className="rounded-xl border border-slate-700 bg-gradient-to-br from-slate-900 to-slate-900/40 px-5 py-4">
      <div className="flex items-start gap-3 flex-wrap">
        <div className="min-w-0 flex-1">
          <div className="text-[12px] text-slate-400">ბოლო გაშვება · {t.run_at ? `${kaDay(t.run_at)}, ${t.run_at.slice(11, 16)}` : '—'}
            {t.as_of && <> · ბაზრის დღე <b className="text-slate-300">{kaDay(t.as_of, false)}</b></>}
            {t.run_at && !t.done && <span className="ml-2 text-yellow-300">⏳ ახლა მიმდინარეობს</span>}</div>
          <div className="text-lg font-semibold text-slate-100 mt-1 leading-snug">{t.error && !t.run_at ? 'ბოლო გაშვების პასუხი ვერ მოიძებნა' : story}</div>
        </div>
        <span className={`shrink-0 text-[12px] px-2.5 py-1 rounded-full border ${needs ? 'border-amber-600 bg-amber-950/50 text-amber-200' : 'border-emerald-800 bg-emerald-950/40 text-emerald-200'}`}>
          {needs ? `🔔 შენგან საჭიროა: ${needs}` : '✅ შენგან არაფერია საჭირო'}</span>
      </div>
      <div className="grid grid-cols-2 md:grid-cols-4 gap-2 mt-3">
        <Stat icon="🟢" n={bought.length} label="იყიდა" cls="border-emerald-800 bg-emerald-950/30 text-emerald-200" />
        <Stat icon="🔴" n={sold.length} label="გაყიდა" cls="border-rose-800 bg-rose-950/30 text-rose-200" />
        <Stat icon="⏳" n={wait.length} label="ორდერი ელოდება" cls="border-sky-800 bg-sky-950/30 text-sky-200" />
        <Stat icon="✖" n={no.length} label="არ იყიდა" cls="border-slate-700 bg-slate-800/40 text-slate-300" />
      </div>
      {t.opus && (
        <details className="mt-3">
          <summary className="cursor-pointer text-[12px] text-slate-400 hover:text-slate-200">🧠 Claude-ის კომენტარი ამ გაშვებაზე</summary>
          <div className="mt-1 text-[12px] text-slate-300 leading-relaxed">{t.opus}</div>
        </details>
      )}
    </div>
  )
}

function Col({ title, cls, children, empty, n }) {
  return (
    <div className={`min-w-0 rounded-lg border bg-slate-900/40 px-4 py-3 ${cls}`}>
      <div className="text-sm font-semibold text-slate-100 mb-2">{title} {n != null && <span className="text-slate-500 font-normal">· {n}</span>}</div>
      {empty}
      {children}
    </div>
  )
}

function BuyCard({ b, onOpenChart }) {
  const stopPct = b.stop && b.entry ? (b.stop / b.entry - 1) * 100 : null
  const tgtPct = b.target && b.entry ? (b.target / b.entry - 1) * 100 : null
  return (
    <div className="rounded-md border border-emerald-900/70 bg-emerald-950/20 px-3 py-2">
      <div className="flex items-baseline gap-2">
        <Tick t={b.ticker} onOpenChart={onOpenChart} extra={{ opened: b.opened, entry: b.entry }} />
        <span className="text-[11px] text-slate-400">{b.book === 'FULL' ? '📗 FULL' : '📘 STRICT'}</span>
        <span className={`ml-auto font-mono text-[12px] ${tone(b.unrealized_pct)}`}>{b.unrealized_pct != null ? `${sgn(b.unrealized_pct)}%` : ''}</span>
      </div>
      <div className="text-[11px] text-slate-400 truncate" title={b.setup}>{b.setup}</div>
      <div className="text-[13px] text-slate-200 mt-1 font-mono">{b.shares ?? '?'} × {money(b.entry)} = <b>{money(b.value ?? (b.shares && b.entry ? b.shares * b.entry : null))}</b></div>
      <div className="text-[11px] text-slate-500 mt-0.5">
        {b.stop != null && <span className="text-red-300/80">სტოპი {money(b.stop)}{stopPct != null && ` (${stopPct.toFixed(0)}%)`}</span>}
        {b.target != null && <span className="ml-2 text-emerald-300/80">მიზანი {money(b.target)}{tgtPct != null && ` (+${tgtPct.toFixed(0)}%)`}</span>}
      </div>
    </div>
  )
}

function TodayCols({ ov, dv, onOpenChart }) {
  const t = ov?.today || {}
  const [open, setOpen] = useState({})
  const bought = [...(t.bought || []), ...dv.fullNew]
  const sold = t.sold || []
  const recent = (ov?.closed || []).filter(c => c.ticker && c.ticker !== '—').sort((a, b) => String(b.closed).localeCompare(String(a.closed))).slice(0, 4)
  const wait = [...(t.placed || []).map(p => ({ ...p, isNew: true, bars_left: 5 })), ...(t.waiting || [])]
  const no = [...(t.expired || []).map(x => ({ ...x, kind: 'expired' })), ...(t.skipped || []).map(x => ({ ...x, kind: 'skipped' }))]
  return (
    <div className="grid md:grid-cols-3 gap-3 items-start">
      <Col title="🟢 იყიდა" n={bought.length} cls="border-emerald-900/70"
        empty={!bought.length && <div className="text-[12px] text-slate-500">ამ გაშვებაზე არაფერი უყიდია.</div>}>
        <div className="space-y-2">{bought.map(b => <BuyCard key={b.book + b.ticker} b={b} onOpenChart={onOpenChart} />)}</div>
      </Col>
      <Col title="🔴 გაყიდა" n={sold.length} cls="border-rose-900/70"
        empty={!sold.length && <div className="text-[12px] text-slate-500">ამ გაშვებაზე არაფერი გაუყიდია.</div>}>
        <div className="space-y-2">
          {sold.map(s => (
            <div key={s.ticker} className="rounded-md border border-rose-900/70 bg-rose-950/20 px-3 py-2">
              <div className="flex items-baseline gap-2">
                <Tick t={s.ticker} onOpenChart={onOpenChart} />
                <span className={`ml-auto font-mono font-semibold ${tone(s.pnl)}`}>{pnl$(s.pnl)}</span>
              </div>
              <div className="text-[11px] text-slate-400">{EXIT_KA(s.reason)} · გაყიდა {money(s.exit)}{s.opened && ` · ეჭირა ${s.opened.slice(5)}-დან`}</div>
            </div>
          ))}
        </div>
        {recent.length > 0 && (
          <div className="mt-3 pt-2 border-t border-slate-800">
            <div className="text-[11px] text-slate-500 mb-1">ბოლო გაყიდვები</div>
            {recent.map(c => (
              <div key={c.ticker + c.closed} className="flex items-baseline gap-2 text-[12px] py-0.5">
                <Tick t={c.ticker} onOpenChart={onOpenChart} cls="text-[12px]" />
                <span className="text-slate-500">{String(c.closed).slice(5)}</span>
                <span className="text-slate-500 truncate">{EXIT_KA(c.reason)}</span>
                <span className={`ml-auto font-mono ${tone(c.pnl)}`}>{pnl$(c.pnl)}</span>
              </div>
            ))}
          </div>
        )}
      </Col>
      <Col title="⏳ ელოდება / ✖ არ იყიდა" cls="border-slate-700"
        empty={!wait.length && !no.length && <div className="text-[12px] text-slate-500">ორდერი არ ელოდება.</div>}>
        {wait.length > 0 && <div className="space-y-1.5 mb-3">
          <div className="text-[11px] text-slate-500">⏳ ორდერი ელოდება ფასის ჩამოსვლას</div>
          {wait.map(w => (
            <div key={w.ticker} className="rounded-md border border-sky-900/70 bg-sky-950/20 px-3 py-1.5 text-[12px]">
              <div className="flex items-baseline gap-2">
                <Tick t={w.ticker} onOpenChart={onOpenChart} cls="text-[13px]" />
                {w.isNew && <span className="text-[10px] px-1 rounded bg-sky-800 text-sky-100">ახალი</span>}
                <span className="ml-auto text-slate-400">დარჩა {w.bars_left ?? '?'} დღე</span>
              </div>
              <div className="text-slate-400">იყიდის, თუ ფასი <b className="text-sky-300 font-mono">{money(w.below)}</b>-ზე ქვემოთ ჩამოვა და მწვანედ დაიხურება</div>
            </div>
          ))}
        </div>}
        {no.length > 0 && <div className="space-y-1">
          <div className="text-[11px] text-slate-500">✖ არ იყიდა — რატომ</div>
          {no.map(x => (
            <div key={x.kind + x.ticker} className="text-[12px] leading-snug flex gap-2">
              <Tick t={x.ticker} onOpenChart={onOpenChart} cls="text-[12px] shrink-0" />
              <span className={`min-w-0 break-words cursor-pointer ${x.kind === 'skipped' ? 'text-slate-400' : 'text-slate-500'} ${open[x.ticker] ? '' : 'line-clamp-2'}`}
                title={x.why} onClick={() => setOpen(o => ({ ...o, [x.ticker]: !o[x.ticker] }))}>
                {x.kind === 'skipped' ? '🧠 Claude-მა უარი თქვა: ' + String(x.why || '').replace(/^🧠 opus:\s*/, '') : WHY_KA(x.why)}
              </span>
            </div>
          ))}
        </div>}
      </Col>
    </div>
  )
}

// 📗 FULL — Claude's own book: its latest take / skip list (full_decisions_today.json, written by the 19:15 routine)
function FullStrip({ ov }) {
  const f = ov?.today?.full || {}
  const rows = f.rows || []
  const takes = rows.filter(r => r.action === 'take'), skips = rows.filter(r => r.action !== 'take')
  const runDay = (ov?.today?.run_at || '').slice(0, 10)
  const fresh = f.at && f.at.slice(0, 10) === runDay
  const [open, setOpen] = useState(false)
  if (!f.at) return null
  return (
    <div className="rounded-lg border border-emerald-900/50 bg-slate-900/40 px-4 py-2.5">
      <button className="w-full text-left flex items-center gap-2 flex-wrap text-[12px]" onClick={() => setOpen(o => !o)}>
        <span className="font-semibold text-slate-200">📗 FULL (Claude-ის წიგნი)</span>
        {fresh ? <span className="text-slate-400">დღევანდელი გადაწყვეტილება {f.at.slice(11)}:</span>
          : <span className="text-amber-300">დღეს გადაწყვეტილება ჯერ არ მიუღია · ბოლო {kaDay(f.at, false)}, {f.at.slice(11)}:</span>}
        {takes.map(r => (
          <span key={r.ticker} className="px-1.5 rounded bg-emerald-900 text-emerald-200">✓ {r.ticker}{r.size != null && r.size !== 1 ? ` ×${r.size}` : ''}</span>
        ))}
        {!takes.length && <span className="text-slate-400">არაფერი აიღო</span>}
        {skips.length > 0 && <span className="text-slate-500">· ✖ {skips.length} გამოტოვა</span>}
        <span className="ml-auto text-slate-500">{open ? '▾' : '▸ რატომ'}</span>
      </button>
      {open && <div className="mt-2 space-y-1">
        {[...takes, ...skips].map(r => <div key={r.ticker} className="text-[12px] text-slate-400"><b className={r.action === 'take' ? 'text-emerald-300' : 'text-slate-300'}>{r.action === 'take' ? '✓' : '✖'} {r.ticker}</b> — {r.reason}</div>)}
      </div>}
    </div>
  )
}

function Holdings({ ov, dv, onOpenChart, pendingNode }) {
  const { pos } = dv
  const asOf = ov?.today?.as_of
  const bars = Object.fromEntries((ov?.today?.held || []).map(h => [h.ticker, h.bars]))
  const tot = pos.reduce((s, p) => s + (p.unrealized ?? 0), 0)
  return (
    <div className="min-w-0 overflow-x-auto rounded-lg border border-slate-800 bg-slate-900/40 px-4 py-3">
      <div className="flex items-baseline gap-3 flex-wrap mb-2">
        <span className="text-sm font-semibold text-slate-100">💼 რა მიჭირავს — {pos.length} პოზიცია</span>
        <span className={`text-[12px] font-mono ${tone(tot)}`}>ჯამში {pnl$(tot)}</span>
        <span className="text-[11px] text-slate-500">ფასები {pos[0]?.last_date || '—'} · 📘 STRICT = წესები · 📗 FULL = Claude</span>
      </div>
      {pos.length > 0 && (
        <table className="w-full text-[12px]">
          <thead className="text-slate-500"><tr>{['', 'ტიკერი', 'სეტაპი', 'იყიდა', 'დღე', 'შესვლა', 'ახლა', 'P&L', '%', 'სტოპამდე'].map(h => <th key={h} className="px-2 py-1 text-left font-medium whitespace-nowrap">{h}</th>)}</tr></thead>
          <tbody>
            {pos.map(p => {
              const isNew = asOf && p.opened === asOf
              const room = p.stop != null && p.last ? (p.stop / p.last - 1) * 100 : null
              return (
                <tr key={p.book + p.ticker} className={`border-t border-slate-800 hover:bg-slate-800/40 ${isNew ? 'bg-emerald-950/20' : ''}`}>
                  <td className="px-2 py-1">{p.book}</td>
                  <td className="px-2 py-1 whitespace-nowrap"><Tick t={p.ticker} onOpenChart={onOpenChart} extra={{ opened: p.opened, entry: p.entry }} cls="text-[12px]" />
                    {isNew && <span className="ml-1 text-[10px] px-1 rounded bg-emerald-800 text-emerald-100">ახალი</span>}</td>
                  <td className="px-2 py-1 text-slate-400 truncate max-w-[220px]" title={p.edge}>{p.edge}</td>
                  <td className="px-2 py-1 text-slate-500 whitespace-nowrap">{String(p.opened || '').slice(5)}</td>
                  <td className="px-2 py-1 text-slate-500 font-mono">{bars[p.ticker] ?? '—'}</td>
                  <td className="px-2 py-1 font-mono">{money(p.entry)}</td>
                  <td className="px-2 py-1 font-mono text-slate-300">{p.last != null ? money(p.last) : '—'}</td>
                  <td className={`px-2 py-1 font-mono ${tone(p.unrealized)}`}>{pnl$(p.unrealized)}</td>
                  <td className={`px-2 py-1 font-mono font-semibold ${tone(p.unrealized_pct)}`}>{p.unrealized_pct != null ? `${sgn(p.unrealized_pct)}%` : '—'}</td>
                  <td className="px-2 py-1 font-mono text-red-300/80 whitespace-nowrap" title={p.stop != null ? `სტოპი ${money(p.stop)}` : ''}>{room != null ? `${room.toFixed(1)}%` : '—'}</td>
                </tr>
              )
            })}
          </tbody>
        </table>
      )}
      {pendingNode && <details className="mt-3"><summary className="cursor-pointer text-[11px] text-slate-400 hover:text-slate-200">🎯 მოლოდინში მყოფი ორდერების დეტალები</summary><div className="mt-2">{pendingNode}</div></details>}
    </div>
  )
}

const PRED_KA = p => {
  if (!p) return ''
  const lv = { signal_low: 'ბარის მინიმუმი', signal_high: 'ბარის მაქსიმუმი', signal_open: 'გახსნა', signal_close: 'დახურვა' }[p.level] || (p.level != null ? `$${p.level}` : '')
  const val = p.level_value != null ? ` ($${Number(p.level_value).toFixed(2)})` : ''
  return { close_below: `${p.bars} ბარში დახურვა ${lv}${val}-ის ქვემოთ`, close_above: `${p.bars} ბარში დახურვა ${lv}${val}-ის ზემოთ`,
    low_holds: `${p.bars} ბარში ${lv}${val} გაძლებს`, return_over: `${p.bars} ბარში ≥ +${p.pct}%`, return_under: `${p.bars} ბარში ≤ −${p.pct}%` }[p.kind] || p.kind
}

// 🎭 two stories per candidate (brain/stories.py): ours vs the contrarian reading, each settled by the bars later
function Stories({ ov, onOpenChart }) {
  const q = ov?.stories || {}
  const rec = [...(q.recent || [])].reverse()
  const last = rec[0]?.signal_date
  const rows = rec.filter(e => e.signal_date === last)
  const [open, setOpen] = useState({})
  if (!rec.length) return null
  const mark = v => (v === true ? '✓' : v === false ? '✗' : '…')
  return (
    <div className="rounded-lg border border-fuchsia-900/60 bg-fuchsia-950/10 px-4 py-3">
      <div className="flex items-center gap-3 flex-wrap mb-2">
        <span className="text-sm font-semibold text-slate-100">🎭 ორი ისტორია — ჩვენი და საწინააღმდეგო</span>
        <span className="text-[11px] text-slate-400">ბარი {last} · სულ {q.stories} · შეფასდა {q.scored}
          {q.scored ? ` · ჩვენი მართალი ${q.ours_true_pct}% · საწინააღმდეგო ${q.contra_true_pct}% · lean ${q.lean_right_pct ?? '—'}%` : ' · შეფასება 1-10 ბარში'}</span>
      </div>
      <div className="space-y-1.5">
        {rows.map(e => {
          const k = e.ticker + e.signal_date, sc = e.scored
          return (
            <div key={k} className="rounded bg-slate-900/50">
              <button onClick={() => setOpen(o => ({ ...o, [k]: !o[k] }))} className="w-full text-left px-3 py-1.5 flex items-center gap-2 text-[12px]">
                <span className="font-bold text-sky-300 w-14">{e.ticker}</span>
                <span className="text-slate-500 truncate max-w-[180px]">{e.setup}</span>
                <span className={`px-1.5 rounded ${e.lean === 'contra' ? 'bg-red-900/70 text-red-200' : 'bg-emerald-900 text-emerald-200'}`}>{e.lean === 'contra' ? '🔴 საწინააღმდეგოს ენდობა' : '🟢 ჩვენსას ენდობა'} · {Math.round((e.confidence || 0) * 100)}%</span>
                {sc && <span className="text-slate-300">ჩვენი {mark(sc.ours_true)} · საწინ. {mark(sc.contra_true)}</span>}
                <span className="ml-auto text-slate-500">{open[k] ? '▾' : '▸'}</span>
              </button>
              {open[k] && (
                <div className="px-3 pb-2 grid md:grid-cols-2 gap-3 text-[13px] leading-relaxed">
                  <div className="rounded border border-emerald-900/60 px-2 py-1.5">
                    <div className="text-[11px] text-emerald-300 mb-0.5">🟢 ჩვენი ისტორია {sc && mark(sc.ours_true)}</div>
                    <div className="text-slate-200">{e.ours?.story}</div>
                    <div className="text-[11px] text-slate-400 mt-1">→ {PRED_KA(e.ours?.prediction)}</div>
                  </div>
                  <div className="rounded border border-red-900/60 px-2 py-1.5">
                    <div className="text-[11px] text-red-300 mb-0.5">🔴 საწინააღმდეგო ისტორია {sc && mark(sc.contra_true)}</div>
                    <div className="text-slate-200">{e.contra?.story}</div>
                    <div className="text-[11px] text-slate-400 mt-1">→ {PRED_KA(e.contra?.prediction)}</div>
                  </div>
                  <div className="md:col-span-2 text-[11px] text-slate-500">რატომ: {e.why} · {e.by} · <button className="text-sky-400 hover:underline" onClick={() => onOpenChart?.({ ticker: e.ticker })}>ჩარტი</button></div>
                </div>
              )}
            </div>
          )
        })}
      </div>
    </div>
  )
}

function SystemDetail({ ov, dv, onRebuild, rebuilding }) {
  const st = ST[dv.sysStatus], hb = ov?.heartbeat || {}, s = (ov?.summary || [])[0]
  return (
    <div className={`rounded border px-3 py-2 ${st.cls}`}>
      <div className="flex items-center gap-3 flex-wrap">
        <span className="text-sm font-semibold">{st.icon} სისტემა: {st.label}</span>
        <span className="text-[11px] opacity-80">რეპორტი {ov?.summary_at || '—'} · მონაცემი {s?.db_session || '—'}-მდე · {HB[hb.status] || '⚪'} heartbeat {hb.at ? hb.at.slice(5, 16).replace('T', ' ') : ''}</span>
        <span className="flex-1" />
        <button onClick={onRebuild} disabled={rebuilding} className="bg-slate-800/80 hover:bg-slate-700 rounded px-2 py-0.5 text-[11px] text-slate-200">{rebuilding ? '…' : '↻ განახლება'}</button>
      </div>
      {ov?.vol_target && !ov.vol_target.error && (
        <div className="mt-1 text-[11px] text-slate-300" title={`${ov.vol_target.study} · forward ${ov.vol_target.forward}`}>
          🌡 vol-target (ჩრდილი — ვაჭრობას არ ცვლის): SPY 20-დღიანი ვოლატილობა {(ov.vol_target.rv20 * 100).toFixed(1)} % → <b className={ov.vol_target.slots < ov.vol_target.slots_live ? 'text-amber-300' : 'text-emerald-300'}>{ov.vol_target.slots} სლოტი</b>
          <span className="text-slate-500"> (Brain იყენებს {ov.vol_target.slots_live}-ს · {ov.vol_target.as_of})</span>
        </div>
      )}
      {ov?.atr_size && !ov.atr_size.error && (ov.atr_size.rows || []).length > 0 && (
        <div className="mt-0.5 text-[11px] text-slate-300" title={ov.atr_size.study}>
          📏 ATR-ზომა (ჩრდილი — ვაჭრობას არ ცვლის): {ov.atr_size.rows.map(r => `${r.ticker} ×${r.w.toFixed(2)}`).join(' · ')}
          <span className="text-slate-500"> (ჩადებული {Math.round(ov.atr_size.gross_shadow * 100)} % ნაცვლად {Math.round(ov.atr_size.gross_live * 100)} %-ისა · ×1 = თანაბარი 10 %)</span>
        </div>
      )}
      <div className="mt-1.5 grid md:grid-cols-2 gap-x-4">
        {(ov?.health || []).map(h => (
          <div key={h.check} className="text-[11px] text-slate-300"><span>{h.status === 'OK' ? '✅' : h.status === 'WARN' ? '⚠️' : '⛔'} {h.check}</span><span className="text-slate-500"> — {h.detail}</span></div>
        ))}
      </div>
    </div>
  )
}

function SetupsBlock({ ov }) {
  const drift = ov?.drift || []
  if (!drift.length) return null
  const dCount = k => drift.filter(r => r.status_code === k).length
  const dRows = drift.filter(r => r.status_code === 'broken' || r.status_code === 'weakening' || r.status_code === 'watch').sort((a, b) => (a.post_mean ?? 0) - (b.post_mean ?? 0))
  return (
    <div className="rounded border border-slate-800 bg-slate-900/40 px-3 py-2">
      <div className="text-sm font-semibold text-slate-100">📊 სეტაპები <span className="text-[11px] font-normal text-slate-300">🟢 {dCount('healthy')} · 🔵 {dCount('watch')} · 🟡 {dCount('weakening')} · 🔴 {dCount('broken')} · ⚪ {dCount('insufficient') + dCount('no_fires')}</span></div>
      <div className="flex flex-wrap gap-1 mt-1.5">
        {dRows.map(r => {
          const sig = r.post_hi != null && r.post_hi < 0
          return <span key={r.setup} title={`${r.reason}\n[${r.post_lo}, ${r.post_hi}] · ${r.post_days} დღე`} className={`px-1.5 py-0.5 rounded text-[11px] ${r.status_code === 'broken' ? 'bg-red-900 text-red-200' : sig ? 'bg-amber-800 text-amber-100' : 'bg-slate-800 text-amber-200/90'}`}>
            {r.status_code === 'broken' ? '🔴' : r.status_code === 'watch' ? '🔵' : '🟡'} {r.title} <span className="opacity-70">{r.ref_mean?.toFixed?.(2)} → {r.post_mean?.toFixed?.(2)}</span></span>
        })}
      </div>
      <div className="text-[10px] text-slate-500 mt-1">BRAIN_DRIFT_V2: 🟡 = ბოლო პერიოდი სეტაპის საკუთარ ისტორიაში იშვიათად ცუდია (BH q ≤ 0.10, ყველა სეტაპზე კორექციით); 🔵 = მხოლოდ დასაკვირვებელი (p ≤ 0.05, კორექციის გარეშე); 🔴 = 2 ზედიზედ ცუდი კვარტალი.</div>
    </div>
  )
}

// 🎲 posterior win% with an 80 % Beta interval (user 2026-11-14 "daamate") — display only. brain/learn.py posterior_table():
// prior = the edge's 20-year win weighted as 20 trades; the dot = the value calibrate() acts on; dashed marks = its demote 45 % /
// promote 58 % thresholds. An edge without a historical win has no prior in the rule (raw realized win, flat-prior interval).
function PosteriorBlock() {
  const [rows, setRows] = useState(null)
  useEffect(() => { api.brainLearningLog().then(d => setRows(d?.posterior ?? 'old')).catch(() => setRows('old')) }, [])
  if (rows == null) return null
  const W = 140, x = v => 4 + v * (W - 8)
  const ZONE = { few: 'ცოტა ტრეიდი — წესი ჯერ ვერ მოქმედებს', unclear: 'გაურკვეველი', demote: 'ქვედა ზღვარს ქვემოთ', promote: 'ზედა ზღვარს ზემოთ' }
  return (
    <div className="rounded border border-slate-800 bg-slate-900/40 px-3 py-2">
      <div className="text-sm font-semibold text-slate-100">🎲 სეტაპის win% — ბაიესური შეფასება <span className="text-[11px] font-normal text-slate-400">· 80 % ინტერვალი · 📘 STRICT დახურული ტრეიდები</span></div>
      {!Array.isArray(rows) ? <div className="text-[12px] text-slate-400 mt-1">გამოჩნდება backend-ის შემდეგი გადატვირთვის მერე.</div>
        : rows.length === 0 ? <div className="text-[12px] text-slate-400 mt-1">დახურული ტრეიდი ჯერ არ არის.</div> : (
        <table className="w-full text-[12px] mt-1">
          <thead className="text-slate-400"><tr>
            <th className="text-left font-normal">სეტაპი</th><th className="text-right font-normal">ტრეიდი</th>
            <th className="text-right font-normal">ისტორია</th><th className="text-right font-normal">რეალური</th>
            <th className="text-right font-normal">posterior</th><th className="text-right font-normal pr-2">80 %</th>
            <th className="font-normal"></th><th className="text-left font-normal">სად არის</th></tr></thead>
          <tbody>{rows.map(r => (
            <tr key={r.edge} className="border-t border-slate-800">
              <td className="py-0.5 pr-2 text-slate-200">{r.title || r.edge}</td>
              <td className="text-right font-mono">{r.wins}/{r.n}</td>
              <td className="text-right font-mono text-slate-300">{r.prior ? Math.round(r.hist_win * 100) + '%' : <span title="ისტორიული win% რეესტრში არ არის — წესი prior-ის გარეშე, პირდაპირ რეალურ win%-ს იყენებს">—</span>}</td>
              <td className="text-right font-mono text-slate-300">{Math.round(r.realized_win * 100)}%</td>
              <td className="text-right font-mono text-slate-100">{Math.round(r.posterior * 100)}%</td>
              <td className="text-right font-mono text-slate-300 pr-2">{Math.round(r.lo * 100)}–{Math.round(r.hi * 100)}%</td>
              <td><svg width={W} height="12" aria-hidden="true">
                <line x1={x(0)} x2={x(1)} y1="6" y2="6" stroke="#334155" strokeWidth="1" />
                <line x1={x(0.45)} x2={x(0.45)} y1="1" y2="11" stroke="#94a3b8" strokeDasharray="2 2" />
                <line x1={x(0.58)} x2={x(0.58)} y1="1" y2="11" stroke="#94a3b8" strokeDasharray="2 2" />
                <line x1={x(r.lo)} x2={x(r.hi)} y1="6" y2="6" stroke="#7dd3fc" strokeWidth="3" strokeLinecap="round" />
                <circle cx={x(r.posterior)} cy="6" r="3" fill="#e2e8f0" />
              </svg></td>
              <td className="text-slate-300">{ZONE[r.zone] || r.zone}{!r.prior && <span className="text-amber-200/90"> · prior არ აქვს</span>}</td>
            </tr>))}</tbody>
        </table>)}
      <div className="text-[11px] text-slate-400 mt-1">მხოლოდ ჩვენებაა, წესს არ ცვლის. prior = სეტაპის 20-წლიანი win%, წონა ≈ 20 ტრეიდი. წერტილი = რასაც წესი იყენებს; წყვეტილი ხაზები = 45 % (დაქვეითება, ≥ 8 ტრეიდიდან) და 58 % (დაწინაურების წინადადება, ≥ 12 ტრეიდიდან). ფართო ზოლი = ჯერ ცოტა ვიცით.</div>
    </div>
  )
}

function RoutineNotes({ ov }) {
  const ds = (ov?.notes || []).filter(n => n.source === 'routine').map(n => n.date).sort()
  const last = ds[ds.length - 1]
  const notes = (ov?.notes || []).filter(n => n.source === 'routine' && n.date === last)
  if (!notes.length) return null
  return (
    <div className="rounded border border-violet-900/50 bg-violet-950/20 px-3 py-2">
      <div className="text-[12px] font-semibold text-violet-300 mb-1">🧠 რუტინის ჩანაწერები — {last}</div>
      {notes.map(n => <div key={n.id} className="text-[12px] text-slate-300"><span className="text-slate-500 mr-1">[{n.kind}]</span>{n.text}</div>)}
    </div>
  )
}

export default function BrainOverview({ tab = 'home', ov, onOpenChart, onRebuild, rebuilding, onAutoAnswer, answering, onChanged, pendingNode }) {
  const dv = useDerived(ov)
  if (!ov) return <div className="text-xs text-slate-500 my-3">იტვირთება…</div>
  if (tab === 'home') return (
    <div className="space-y-4">
      <TodayHeader ov={ov} dv={dv} />
      <NeedsYou ov={ov} dv={dv} onChanged={onChanged} onAutoAnswer={onAutoAnswer} answering={answering} />
      <TodayCols ov={ov} dv={dv} onOpenChart={onOpenChart} />
      <FullStrip ov={ov} />
      <KpiRow ov={ov} dv={dv} />
      <Holdings ov={ov} dv={dv} onOpenChart={onOpenChart} pendingNode={pendingNode} />
      <Stories ov={ov} onOpenChart={onOpenChart} />
      <Weekly ov={ov} />
    </div>
  )
  if (tab === 'perf') return (
    <div className="space-y-3">
      <div className="flex gap-3 flex-wrap">
        <BookCard b={dv.strict} accent="border-sky-800" />
        <BookCard b={dv.full} accent="border-emerald-800" />
      </div>
      <BooksChart history={ov.history} vtWeight={ov.vt_weight} lvWeight={ov.lv_weight} />
      <SlotCard b={ov.slotbook} onOpenChart={onOpenChart} />
      <E1Card e={ov.e1book} onOpenChart={onOpenChart} />
      <ShadowCard s={ov.shadow} onOpenChart={onOpenChart} />
    </div>
  )
  return (
    <div className="space-y-3">
      <SystemDetail ov={ov} dv={dv} onRebuild={onRebuild} rebuilding={rebuilding} />
      <SetupsBlock ov={ov} />
      <PosteriorBlock />
      <Proposals ov={ov} onChanged={onChanged} />
      <Answers ov={ov} />
      <div className="grid md:grid-cols-2 gap-3"><RoutineNotes ov={ov} /><Schedule schedule={ov.schedule} /></div>
    </div>
  )
}
