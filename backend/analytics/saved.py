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
_L = threading.RLock()        # re-entrant: favourites() may re-link combinations while add / update already hold it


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


def _wk(ws):
    return "&".join(sorted(f"{w['id']}@{int(w.get('lag') or 0)}" for w in ws or []))


def _link(F):
    """combination → its situation (user 2026-11-08: "S3 da misi Sesabamisi signali iyos S3-1, S3-2"). A miner row saves the
    situation from its two strongest words and the combination with all its words, so parent = the situation whose words equal
    the combination's first two words (fallback: situation saved from the same code). Code S12-1, S12-2 … is assigned once, in
    save order, and never renumbered (deleting S12-1 does not turn S12-2 into S12-1). Returns True when something changed."""
    sits = [f for f in F if f["kind"] == "situation"]
    by_w = {_wk(f["words"]): f["id"] for f in sits}
    by_t = {json.dumps(f["from"]["terms"], sort_keys=True): f["id"] for f in sits if (f.get("from") or {}).get("terms")}
    used = {}
    for f in F:
        if f["kind"] == "combo" and f.get("code"):
            p, k = f["code"].rsplit("-", 1); used[p] = max(used.get(p, 0), int(k))
    for f in sits:                                                    # numbering survives deleting the last child
        if f.get("next_child"):
            used[f["id"]] = max(used.get(f["id"], 0), int(f["next_child"]) - 1)
    ch = False
    for f in F:
        if f["kind"] != "combo" or f.get("code"):
            continue
        par = by_w.get(_wk((f.get("words") or [])[:2])) or by_t.get(json.dumps(f.get("terms"), sort_keys=True))
        if par:
            used[par] = used.get(par, 0) + 1; f["parent"] = par; f["code"] = f"{par}-{used[par]}"; ch = True
    for f in sits:
        if used.get(f["id"]) and f.get("next_child") != used[f["id"]] + 1:
            f["next_child"] = used[f["id"]] + 1; ch = True
    return ch


def favourites():
    F = _read(FAV, [])
    if any(f["kind"] == "combo" and not f.get("code") for f in F):
        with _L:
            F = _read(FAV, [])
            if _link(F):
                _write(FAV, F)
    return F


def code(f):
    """what the user sees: S3 for a situation, S3-1 for its combination (C… only when no saved situation matches it)."""
    return f.get("code") or f["id"]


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
        fav.setdefault("row", True)                                     # new saves show on the Superchart ⭐ row at once (user 2026-11-08: S33 missing); 📊 turns it off
        F.append(fav); _link(F); _write(FAV, F)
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
