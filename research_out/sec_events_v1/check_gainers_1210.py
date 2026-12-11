"""Which of the 12-10 top gainers had an SEC filing around the spike (descriptive; after the 12-11 SEC update).
Lists every filing accepted 12-04 .. 12-11 ET per gainer, with the session it became knowable and the daily-row state."""
import sys
import numpy as np, pandas as pd
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from sec_events import FORM_LIST, ITEM_BITS, OUT

tg = pd.read_csv("/Users/sachoki/Desktop/sachoki-desktop/research_out/gainers_pre_v1/today_gainers.csv")
D = pd.read_parquet(f"{OUT}/daily.parquet", filters=[("d", ">=", pd.Timestamp("2026-12-09"))],
                    columns=["ticker", "d", "sym", "cik", "news_t", "news_pre_t", "items_t", "news_age", "b424_age",
                             "b5_age", "shelf_age", "pend_n", "rs_age", "shares", "rot", "mcap"])
D["sym"] = D.sym.astype(str); D["d"] = pd.to_datetime(D.d)
F = pd.read_parquet(f"{OUT}/filings.parquet")
F["acc_et"] = pd.to_datetime(F.acc_et)
F = F[(F.acc_et >= "2026-12-04") & (F.acc_et < "2026-12-12")]
names = FORM_LIST
inv_bits = {v: k for k, v in ITEM_BITS.items()}


def items(b):
    return ",".join(inv_bits[v] for v in sorted(inv_bits) if int(b) & v)


print(f"filings store max accepted: {pd.read_parquet(f'{OUT}/filings.parquet', columns=['acc_et']).acc_et.max()}")
n_day = 0
for _, g in tg.iterrows():
    t = g.ticker.split("~")[0]
    r = D[(D.sym == t) & (D.d == "2026-12-10")]
    if r.empty:
        print(f"{t:6s} +{g.ret_pct:5.0f}%  — no daily row / not mapped"); continue
    r = r.iloc[0]
    cik = int(r.cik) if pd.notna(r.cik) and r.cik > 0 else None
    fl = F[F.cik == cik].sort_values("acc_et") if cik else F.iloc[:0]
    lst = "; ".join(f"{f.form}{'[' + items(f.bits) + ']' if f.bits else ''} {f.acc_et:%m-%d %H:%M}" for f in fl.itertuples())
    day = bool(r.news_t) or bool(r.news_pre_t)
    n_day += day
    print(f"{t:6s} +{g.ret_pct:5.0f}%  cik {cik or '-':>8}  filing on 12-10 session: {'YES' if day else 'no '}"
          f"{' items ' + items(r.items_t) if r.items_t else ''} | 424B age {r.b424_age if pd.notna(r.b424_age) else '-'}"
          f" | {lst or 'no filings 12-04..12-11'}")
print(f"\n{n_day}/{len(tg)} had an 8-K/6-K knowable in the 12-10 session")
