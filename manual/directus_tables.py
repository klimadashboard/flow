"""
Helpers for the import scripts that move regional CSV files into Directus tables
(import-land-use.py, import-economy-renewables.py, import-heat-deaths.py, ...).

- ensure_collection(): creates a collection (integer id, given fields, M2O
  relations, public read) if it doesn't exist; adds fields that are missing
- fetch_all(): all rows of a collection (paged)
- sync(): makes the rows of a collection (or of a part of it) equal to the
  given ones, matched on key fields: creates, updates, deletes. Dry-run unless
  write=True.

Only the standard library: urllib, json. Reads DIRECTUS_API_URL and
DIRECTUS_API_TOKEN from ../.env.
"""

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ENV_FILE = os.path.join(HERE, "..", ".env")
PUBLIC_POLICY = "abf8a154-5b1c-4a46-ac9c-7300570f4f17"
BATCH = 2000


def _load_env():
    env = {}
    with open(ENV_FILE, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip("'\"")
    return env


ENV = _load_env()
API = ENV["DIRECTUS_API_URL"].rstrip("/")
TOKEN = ENV["DIRECTUS_API_TOKEN"]


def api(method, path, params=None, body=None, retries=3):
    url = f"{API}/{path.lstrip('/')}"
    if params:
        url += "?" + urllib.parse.urlencode(params)
    data = json.dumps(body).encode() if body is not None else None
    for attempt in range(retries):
        req = urllib.request.Request(url, data=data, method=method, headers={
            "Authorization": f"Bearer {TOKEN}",
            "Content-Type": "application/json",
        })
        try:
            with urllib.request.urlopen(req, timeout=300) as r:
                raw = r.read()
            return json.loads(raw).get("data") if raw else None
        except urllib.error.HTTPError as e:
            text = e.read().decode(errors="replace")[:500]
            if e.code in (429, 502, 503, 504) and attempt < retries - 1:
                time.sleep(5 * (attempt + 1))
                continue
            raise RuntimeError(f"{method} {path} -> {e.code}: {text}") from None
        except (urllib.error.URLError, TimeoutError):
            if attempt < retries - 1:
                time.sleep(5 * (attempt + 1))
                continue
            raise


def exists(collection):
    try:
        api("GET", f"collections/{collection}")
        return True
    except RuntimeError:
        return False


def region_field(note="Region (regions.id)"):
    """The M2O link into regions, indexed (every chart filters on it)."""
    return {"field": "region", "type": "uuid",
            "meta": {"special": ["m2o"], "interface": "select-dropdown-m2o",
                     "options": {"template": "{{name}} ({{layer}})"}, "required": True,
                     "width": "half", "note": note},
            "schema": {"is_nullable": False, "is_indexed": True}}


def field(name, type_, note=None, indexed=False, nullable=True, width="half", precision=None, **meta):
    """precision=(digits, scale) for type "decimal". Use decimal for large values: Directus
    creates "float" as Postgres real (24-bit mantissa, 35768346 is stored as 35768344)."""
    f = {"field": name, "type": type_,
         "meta": {"interface": "input", "width": width, **meta},
         "schema": {"is_nullable": nullable, "is_indexed": indexed}}
    if precision:
        f["schema"].update(numeric_precision=precision[0], numeric_scale=precision[1])
    if note:
        f["meta"]["note"] = note
    return f


def ensure_collection(collection, icon, note, fields, relations=(("region", "regions"),), log=print,
                      accountability="all"):
    """
    Create the collection if missing, then add missing fields, relations and public read.
    accountability=None for large tables: no activity/revision rows per imported item.
    """
    if not exists(collection):
        api("POST", "collections", body={
            "collection": collection,
            "meta": {"icon": icon, "note": note, "accountability": accountability},
            "schema": {},
            "fields": [{"field": "id", "type": "integer",
                        "meta": {"hidden": True, "readonly": True, "interface": "input"},
                        "schema": {"is_primary_key": True, "has_auto_increment": True}}],
        })
        log(f"created collection {collection}")
    have = {f["field"] for f in api("GET", f"fields/{collection}")}
    for f in fields:
        if f["field"] not in have:
            api("POST", f"fields/{collection}", body=f)
            log(f"  + field {collection}.{f['field']}")
    rels = api("GET", f"relations/{collection}") or []
    for name, related in relations:
        if not any(r["field"] == name for r in rels):
            api("POST", "relations", body={
                "collection": collection, "field": name, "related_collection": related,
                "schema": {"on_delete": "CASCADE"},
            })
            log(f"  + relation {collection}.{name} -> {related}")
    perms = api("GET", "permissions", params={
        "filter[collection][_eq]": collection, "filter[policy][_eq]": PUBLIC_POLICY,
        "filter[action][_eq]": "read"})
    if not perms:
        api("POST", "permissions", body={"collection": collection, "action": "read", "fields": ["*"],
                                          "permissions": None, "policy": PUBLIC_POLICY})
        log(f"  + public read on {collection}")


def fetch_all(collection, fields, filter_=None, page=10000):
    out, offset = [], 0
    while True:
        params = {"fields": ",".join(fields), "limit": page, "offset": offset, "sort": "id"}
        if filter_:
            params["filter"] = json.dumps(filter_)
        rows = api("GET", f"items/{collection}", params=params) or []
        out += rows
        if len(rows) < page:
            return out
        offset += page


def _same(a, b):
    if isinstance(a, float) or isinstance(b, float):
        try:
            return abs(float(a) - float(b)) <= 1e-9 * max(1.0, abs(float(a)))
        except (TypeError, ValueError):
            return a == b
    return a == b


def sync(collection, rows, key, filter_=None, write=False, log=print):
    """
    Make the rows of `collection` (within filter_) equal to `rows`, matched on the
    `key` fields. Returns (created, updated, deleted).
    """
    fields = sorted({k for r in rows for k in r} | set(key))
    existing = fetch_all(collection, ["id"] + fields, filter_) if exists(collection) else []
    keyof = lambda r: tuple(str(r.get(k)) for k in key)
    by_key = {}
    for r in existing:
        by_key.setdefault(keyof(r), []).append(r)

    create, update, delete = [], [], []
    seen = set()
    for r in rows:
        k = keyof(r)
        if k in seen:
            raise SystemExit(f"duplicate key {k} in {collection}")
        seen.add(k)
        old = by_key.get(k)
        if not old:
            create.append(r)
            continue
        first, *dupes = old
        delete += [d["id"] for d in dupes]
        diff = {f: v for f, v in r.items() if not _same(first.get(f), v)}
        if diff:
            update.append((first["id"], diff))
    delete += [r["id"] for k, rs in by_key.items() if k not in seen for r in rs]

    log(f"{collection}: {len(create)} new, {len(update)} changed, {len(delete)} to delete "
        f"({len(existing)} existing)")
    if not write:
        return len(create), len(update), len(delete)

    for i in range(0, len(create), BATCH):
        api("POST", f"items/{collection}", body=create[i:i + BATCH])
        log(f"  created {min(i + BATCH, len(create))}/{len(create)}")
    # Rows with the same change are patched together
    groups = {}
    for id_, diff in update:
        groups.setdefault(json.dumps(diff, sort_keys=True), []).append(id_)
    for diff, ids in groups.items():
        for i in range(0, len(ids), BATCH):
            api("PATCH", f"items/{collection}", body={"keys": ids[i:i + BATCH], "data": json.loads(diff)})
    for i in range(0, len(delete), BATCH):
        api("DELETE", f"items/{collection}", body=delete[i:i + BATCH])
    return len(create), len(update), len(delete)


def region_ids(country=None):
    """All region ids (with name, layer, code), optionally of one country."""
    filter_ = {"country": {"_eq": country}} if country else None
    return fetch_all("regions", ["id", "name", "layer", "code", "country"], filter_)
