"""STATE_LEVEL_FAIR_V1 addendum V15 (SPEC_V15.md): 6 targets × 4 fits (D, DV, DL, DLV) — 💥15m increment over the level baseline."""
import os
os.environ['OMP_NUM_THREADS'] = '4'; os.environ['OPENBLAS_NUM_THREADS'] = '4'
import json, time, ast
from pathlib import Path
import numpy as np, pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score
G = Path("/Users/sachoki/Documents/ChatGPT/Goga"); B = G / "hourly_daily_common_link"; R = Path(__file__).resolve().parent
src = (G / "daily_hourly_link/model_link.py").read_text(); ns = {'np': np, 'pd': pd}
exec(compile(ast.Module(body=[n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name in ['prep', 'wauc', 'boot']], type_ignores=[]), 'ext_boot', 'exec'), ns); boot = ns['boot']
T0 = time.time(); log = lambda s: print(f"[{time.time() - T0:7.0f}s] {s}", flush=True)
m = json.loads((B / "meta.json").read_text()); D = m['daily_feature_columns']; P = m['probability_columns']; S2 = m['S1'] + m['fields']; C = m['common_columns']
LV = ['lvl_lo', 'dist_lo', 'lvl_hi', 'dist_hi']; NUM = set(P) | {'dist_lo', 'dist_hi', 'o', 'm', 'c', 'dl', 'dlo', 'crel'}; C = C + ['v15_available']
lev = pd.read_parquet(R / "level.parquet")
v = pd.read_parquet(R / "v15_daily.parquet")
r1 = lambda x: np.round(x * 10) / 10
v['dl'] = r1(v.m) - r1(v.c); v['dlo'] = r1(v.o) - r1(v.m); v['crel'] = v.c / v.cnorm
light = np.where(v.crel.notna(), v.crel < .8, v.c < 4.0)
gold = (v.dl.abs() <= .8) & (v.dlo.abs() <= .8)
blue = (v.o >= 4.5) & (v.m >= 3) & light
rel = (v.o >= v.oq) & (v.m >= v.mq) & (v.crel < .8)
purple = (v.dl >= 0) & ~gold & (v.crel < .8)
v['zone'] = np.select([blue, rel, purple], [1, 2, 3], 0).astype(np.uint8); v['gold'] = gold.astype(np.uint8); v['v15_available'] = 1
VV = ['o', 'm', 'c', 'dl', 'dlo', 'crel', 'zone', 'gold']
lev = lev.merge(v[['ticker', 'ts', 'v15_available'] + VV], on=['ticker', 'ts'], how='left', validate='one_to_one')
lev['v15_available'] = lev.v15_available.fillna(0).astype(np.uint8)
data = {p: pd.read_parquet(B / f"{p}.parquet").merge(lev, on=['ticker', 'ts'], how='left', validate='one_to_one') for p in ['fit', 'test1', 'test2']}
for p, d in data.items(): assert d.lvl_lo.notna().all(), p; log(f'{p} v15 coverage {d.v15_available.mean():.3f}')
V = {'D': D, 'DV': D + VV, 'DL': D + LV, 'DLV': D + LV + VV}
CT = {'orig_15m_gain': ('DV', 'D'), 'fair_15m_gain': ('DLV', 'DL'), 'level_gain': ('DL', 'D')}
TG = {'strict_LL': ('low', 1), 'HL': ('low', 2), 'EQ_LOW': ('low', 3), 'strict_HH': ('high', 1), 'LH': ('high', 2), 'EQ_HIGH': ('high', 3)}
def design(d, name):
    cols = list(dict.fromkeys(C + V[name])); x = d[cols].to_numpy(float)
    cat = np.array([c not in NUM for c in cols]); x[:, cat] = np.where(x[:, cat] == 255, np.nan, x[:, cat]); return x, cat
res = {'spec': 'SPEC.md', 'targets': {}}
for t, (col, val) in TG.items():
    y = {p: d[col].eq(val).to_numpy(int) for p, d in data.items()}; pred = {p: {} for p in ['test1', 'test2']}; z = {'prevalence': {p: float(v.mean()) for p, v in y.items()}, 'auc': {}, 'contrasts': {}}
    for name in V:
        x, cat = design(data['fit'], name)
        mdl = HistGradientBoostingClassifier(max_iter=150, max_leaf_nodes=31, min_samples_leaf=30, l2_regularization=1, learning_rate=.1,
                                             early_stopping=False, random_state=314159, categorical_features=cat).fit(x, y['fit'])
        for p in pred: pred[p][name] = mdl.predict_proba(design(data[p], name)[0])[:, 1]
        log(f"{t} {name}")
    for p in pred:
        d = data[p]; yy = y[p]; yr = d.ts.dt.year.to_numpy(); ci, ab = boot(yy, pred[p], d.ts.to_numpy(), CT)
        z['auc'][p] = {n: float(roc_auc_score(yy, v)) for n, v in pred[p].items()}
        for n, (a, b) in CT.items():
            yrs = {int(v): float(roc_auc_score(yy[yr == v], pred[p][a][yr == v]) - roc_auc_score(yy[yr == v], pred[p][b][yr == v])) for v in np.unique(yr)}
            z['contrasts'].setdefault(n, {})[p] = {'delta_auc': z['auc'][p][a] - z['auc'][p][b], **ci[n], 'by_year': yrs}
    for n, g in z['contrasts'].items():
        vals = [v for p in ['test1', 'test2'] for v in g[p]['by_year'].values()]; g['positive_year_share'] = float(np.mean(np.array(vals) > 0))
        g['passes_bar'] = bool(g['test1']['delta_auc'] >= .01 and g['test2']['delta_auc'] >= .01 and g['positive_year_share'] >= .8)
    res['targets'][t] = z; (R / "results_v15.json").write_text(json.dumps(res, indent=1))
    f = z['contrasts']; log(f"{t} DONE orig {f['orig_15m_gain']['test1']['delta_auc']:+.5f}/{f['orig_15m_gain']['test2']['delta_auc']:+.5f} "
                            f"fair {f['fair_15m_gain']['test1']['delta_auc']:+.5f}/{f['fair_15m_gain']['test2']['delta_auc']:+.5f} "
                            f"level {f['level_gain']['test1']['delta_auc']:+.5f}/{f['level_gain']['test2']['delta_auc']:+.5f}")
log("ALL COMPLETE")
