"""⭐ favourites + 💾 saved analyses (user 2026-11-06). Analytics only — the Brain never reads these.

favourites.json — situations (observable words with lags, + the code they came from) and combinations (terms + their words),
                  ids S1, S2 … / C1, C2 …, de-duplicated by content.
analyses/<id>.json — a whole ⛏ miner result (ticker, range, mode, horizon, every row with its words and numbers), so it opens
                  instantly and survives a backend restart (jobs live in memory only)."""
import os, json, time, threading, uuid, re
from . import paths

DIR = os.path.join(paths.LAKE, "saved")
FAV = os.path.join(DIR, "favourites.json")
AN = os.path.join(DIR, "analyses")
_L = threading.Lock()


def _read(p, default):
    try:
        return json.load(open(p))
    except Exception:
        return default


def _write(p, obj):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    tmp = f"{p}.tmp{os.getpid()}"
    with open(tmp, "w") as f:
        json.dump(obj, f, ensure_ascii=False)
    os.replace(tmp, p)


def _key(item):
    ws = sorted(f"{w['id']}@{int(w.get('lag') or 0)}" for w in item.get("words") or [])
    if item["kind"] == "situation":
        return "S|" + "&".join(ws)
    return "C|" + json.dumps(item.get("terms") or [], sort_keys=True) + "|" + (item.get("mode") or "")


def favourites():
    return _read(FAV, [])


def add_favourite(item):
    if item.get("kind") not in ("situation", "combo"):
        return {"error": "kind = situation | combo"}
    if item["kind"] == "situation" and not item.get("words"):
        return {"error": "situation needs words"}
    if item["kind"] == "combo" and not item.get("terms"):
        return {"error": "combo needs terms"}
    with _L:
        F = favourites(); k = _key(item)
        old = next((f for f in F if f.get("key") == k), None)
        if old:
            return {"fav": old, "existed": True}
        pre = "S" if item["kind"] == "situation" else "C"
        n = max([int(f["id"][1:]) for f in F if f["id"].startswith(pre)] or [0]) + 1
        fav = {**item, "id": f"{pre}{n}", "key": k, "created": time.strftime("%Y-%m-%d %H:%M")}
        fav.setdefault("name", fav["id"])
        F.append(fav); _write(FAV, F)
        return {"fav": fav}


def update_favourite(fid, patch):
    with _L:
        F = favourites(); f = next((x for x in F if x["id"] == fid), None)
        if not f:
            return {"error": "not found"}
        for k in ("name", "note"):
            if k in patch:
                f[k] = str(patch[k])[:200]
        if "row" in patch:                                              # 📊 show on the Superchart ⭐ row (analytics/fav_row.py)
            f["row"] = bool(patch["row"])
        _write(FAV, F); return {"fav": f}


def remove_favourite(fid):
    with _L:
        F = favourites(); G = [f for f in F if f["id"] != fid]
        _write(FAV, G); return {"removed": len(F) - len(G)}


def _meta(a):
    r = a.get("result") or {}
    return {k: a.get(k) for k in ("id", "name", "saved", "note")} | {
        "ticker": r.get("ticker"), "d0": r.get("d0"), "d": r.get("d"), "mode": r.get("mode"), "horizon": r.get("horizon"),
        "tested": r.get("tested"), "actual": r.get("actual"), "best": len(r.get("best") or []), "worst": len(r.get("worst") or [])}


def save_analysis(result, name=None, note=None):
    if not isinstance(result, dict) or not (result.get("best") or result.get("worst")):
        return {"error": "nothing to save (no miner rows)"}
    aid = time.strftime("%Y%m%d") + "-" + uuid.uuid4().hex[:6]
    if not name:
        name = f"{result.get('ticker')} {result.get('d0') + ' → ' if result.get('d0') else ''}{result.get('d')} · {result.get('mode')} · {result.get('horizon')}"
    a = {"id": aid, "name": str(name)[:200], "note": note, "saved": time.strftime("%Y-%m-%d %H:%M"), "result": result}
    _write(os.path.join(AN, f"{aid}.json"), a)
    return {"analysis": _meta(a)}


def _path(aid):
    if not re.fullmatch(r"[0-9]{8}-[0-9a-f]{6}", aid or ""):
        raise ValueError("bad id")
    return os.path.join(AN, f"{aid}.json")


def analyses():
    out = []
    for fn in sorted(os.listdir(AN), reverse=True) if os.path.isdir(AN) else []:
        if fn.endswith(".json"):
            a = _read(os.path.join(AN, fn), None)
            if a:
                out.append(_meta(a))
    return out


def analysis(aid):
    a = _read(_path(aid), None)
    return a or {"error": "not found"}


def rename_analysis(aid, name):
    with _L:
        a = _read(_path(aid), None)
        if not a:
            return {"error": "not found"}
        a["name"] = str(name)[:200]; _write(_path(aid), a); return {"analysis": _meta(a)}


def remove_analysis(aid):
    p = _path(aid)
    if os.path.exists(p):
        os.remove(p); return {"removed": 1}
    return {"removed": 0}
