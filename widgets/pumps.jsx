// 🚀 Pumps — Übersicht desktop widget (2026-10-24). Source of truth: repo widgets/pumps.jsx, copied to
// ~/Library/Application Support/Übersicht/widgets/. Reads the backend (/api/pumps/latest, built nightly by
// backend/pump_analog.py); if the backend is down it falls back to the file. Descriptive analogs, not a signal.

export const command = `curl -s -m 8 http://127.0.0.1:8080/api/pumps/latest || cat "$HOME/Desktop/sachoki-desktop/data/pumps/latest.json"`;

export const refreshFrequency = 10 * 60 * 1000;

// Drag the header to move the card; the position is remembered (localStorage of the Übersicht view).
const POS_KEY = "sachoki_pumps_pos";
const DEFAULT_POS = { x: 12, y: 36 };
const loadPos = () => {
  try {
    const p = JSON.parse(localStorage.getItem(POS_KEY));
    return p && Number.isFinite(p.x) && Number.isFinite(p.y) ? p : DEFAULT_POS;
  } catch (e) {
    return DEFAULT_POS;
  }
};
const startDrag = (e) => {
  const card = e.currentTarget.closest(".card");
  if (!card) return;
  e.preventDefault();
  const sx = e.clientX - card.offsetLeft, sy = e.clientY - card.offsetTop;
  const move = (m) => {
    card.style.left = `${Math.max(0, m.clientX - sx)}px`;
    card.style.top = `${Math.max(0, m.clientY - sy)}px`;
  };
  const up = () => {
    window.removeEventListener("mousemove", move);
    window.removeEventListener("mouseup", up);
    try {
      localStorage.setItem(POS_KEY, JSON.stringify({ x: card.offsetLeft, y: card.offsetTop }));
    } catch (err) {}
  };
  window.addEventListener("mousemove", move);
  window.addEventListener("mouseup", up);
};

export const className = `
  top: 0;
  left: 0;

  .card {
  position: absolute;
  width: 330px;
  font-family: -apple-system, "SF Pro Text", sans-serif;
  font-size: 11.5px;
  color: #e8e8ea;
  background: rgba(22, 22, 26, 0.80);
  -webkit-backdrop-filter: blur(18px);
  border: 1px solid rgba(255, 255, 255, 0.08);
  border-radius: 12px;
  padding: 12px 14px 10px;
  box-shadow: 0 8px 30px rgba(0, 0, 0, 0.35);
  }

  .hd { display: flex; cursor: grab; user-select: none; justify-content: space-between; align-items: baseline; margin-bottom: 8px; }
  .hd b { font-size: 13px; letter-spacing: 0.2px; }
  .mut { color: #9a9aa2; }
  .row { padding: 6px 0; border-top: 1px solid rgba(255, 255, 255, 0.06); }
  .l1 { display: flex; align-items: baseline; gap: 8px; white-space: nowrap; }
  .tk { font-weight: 700; font-size: 12.5px; width: 52px; }
  .up { color: #5fd38d; font-weight: 600; width: 58px; }
  .tag { font-size: 10px; font-weight: 700; padding: 1px 6px; border-radius: 4px; margin-left: auto; }
  .FADE { background: rgba(232, 93, 93, 0.18); color: #ff8a8a; }
  .RUN { background: rgba(95, 211, 141, 0.18); color: #7fe0a6; }
  .TYP { background: rgba(255, 255, 255, 0.08); color: #c8c8ce; }
  .l2 { margin-top: 2px; color: #b4b4bb; }
  .l3 { margin-top: 2px; color: #85858d; font-size: 10.5px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .earn { color: #f0c062; }
  .ft { margin-top: 6px; color: #75757d; font-size: 10px; line-height: 1.35; }
`;

const tagOf = (v = "") =>
  v.startsWith("FADE") ? ["FADE", "сдувается"] : v.startsWith("RUNNER") ? ["RUN", "бегун"] : ["TYP", "обычный"];
const pct = (x) => (x === null || x === undefined ? "—" : `${x > 0 ? "+" : ""}${Math.round(x)}%`);

export const render = ({ output, error }) => {
  let d;
  try {
    d = JSON.parse(output);
  } catch (e) {
    const pos = loadPos();
    return <div className="card" style={{ left: pos.x, top: pos.y }}><div className="hd" onMouseDown={startDrag}><b>🚀 Пампы</b></div><div className="mut">нет данных {error ? String(error).slice(0, 80) : ""}</div></div>;
  }
  const P = d.pumps || [];
  const pos = loadPos();
  return (
    <div className="card" style={{ left: pos.x, top: pos.y }}>
      <div className="hd" onMouseDown={startDrag} title="перетащите, чтобы передвинуть">
        <b>🚀 Пампы · {d.date}</b>
        <span className="mut">{P.length} шт · база {d.history_pumps}</span>
      </div>
      {P.length === 0 && <div className="mut">сегодня пампов ≥ +15% нет</div>}
      {P.slice(0, 8).map((p) => {
        const [cls, word] = tagOf(p.verdict);
        const a = p.analogs || {};
        return (
          <div className="row" key={p.ticker}>
            <div className="l1">
              <span className="tk">{p.ticker}</span>
              <span className="up">{pct(p.ret)}</span>
              <span className="mut">gap {pct(p.gap)} · vol×{p.vol_x}</span>
              {p.earnings && <span className="earn" title="памп на отчёте">📅</span>}
              <span className={`tag ${cls}`}>{word}</span>
            </div>
            <div className="l2">
              аналоги ({a.n}): 20д {pct(a.r20_med)} · отдали ½ {a.p_giveback_half_20}% · ещё +30% {a.p_more30_60}%
              {!p.reliable && <span className="earn"> · 📅 отчёт: аналоги не ранжируют</span>}
            </div>
            {p.headlines && p.headlines[0] && <div className="l3">📰 {p.headlines[0]}</div>}
          </div>
        );
      })}
      <div className="ft">
        Похожие пампы прошлого (40 ближайших). Вне отчётов аналоги ранжируют глубину отката (OOS 2024-26, ρ 0.41),
        но даже лучшие в среднем откатываются. Не сигнал.
      </div>
    </div>
  );
};
