"""
SUPERSEDED for the data: the VGN values (2019–2025, absolute seat-km) now come from
import-pt-supply-csv.py. Running this script with --write would overwrite 2019–2023 with
its own table and --scale. Kept for creating the collections and transport_modes.

Public transport supply (Platzkilometer) per mode into Directus.

Creates (idempotent) two collections:

    transport_modes       lookup: key (PK), label (JSON {lang: text}), vehicle
                          (shape the chart draws: train, suburban_train, metro,
                          tram, bus), color, sort
    transport_pt_supply   data: region (M2O regions), year, mode (M2O
                          transport_modes), type (seat_km, ...), value (absolute,
                          e.g. seat-km, not millions), operator, source,
                          source_link, update

and imports the VGN Platz-km 2019-2023 (Cedric's prototype, source VGN) at the
Metropolregion Nürnberg (decided by the user: there is no VGN region; the
operator field says "VGN").

The source table is in "Mio. Platz-km". Whether that is right (the totals look
like Mrd.) is still to be checked; --scale sets the factor (default 1e6), and a
re-run with another factor updates the values.

Rows are matched on (region, year, mode, type, operator); re-runs only change
what differs.

  python3 manual/import-pt-supply-vgn.py            # dry-run
  python3 manual/import-pt-supply-vgn.py --write
  python3 manual/import-pt-supply-vgn.py --write --scale 1e9
"""

import os
import argparse
import logging
from datetime import date

import requests
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger(__name__)

DIRECTUS_API_URL = os.getenv("DIRECTUS_API_URL").rstrip("/")
HEADERS = {"Authorization": f"Bearer {os.getenv('DIRECTUS_API_TOKEN')}", "Content-Type": "application/json"}
PUBLIC_POLICY = "abf8a154-5b1c-4a46-ac9c-7300570f4f17"

MODES_COLLECTION = "transport_modes"
DATA_COLLECTION = "transport_pt_supply"

METRO_ID = "28a44176-b4e4-441e-9566-335366666fb9"
OPERATOR = "VGN"
SOURCE = "Verkehrsverbund Großraum Nürnberg (VGN)"
TYPE = "seat_km"
YEARS = [2019, 2020, 2021, 2022, 2023]

VEHICLES = ["train", "suburban_train", "metro", "tram", "bus"]
MODES = [
    # key, label de, label en, vehicle, color, sort
    ("regional_train", "Regionalbahn", "Regional train", "train", "#BD3737", 1),
    ("suburban_train", "S-Bahn", "Suburban train", "suburban_train", "#20AA82", 2),
    ("metro", "U-Bahn", "Metro", "metro", "#4880A8", 3),
    ("tram", "Straßenbahn", "Tram", "tram", "#F5AF4A", 4),
    ("bus", "Bus", "Bus", "bus", "#8E5BB5", 5),
]
# Mio. Platz-km per the source table
VALUES = {
    "regional_train": [12.34, 13.49, 13.75, 13.78, 13.77],
    "suburban_train": [4.89, 4.69, 5.08, 5.31, 5.3],
    "metro": [2.85, 2.9, 3.18, 3.41, 3.21],
    "tram": [0.6, 0.58, 0.52, 0.53, 0.55],
    "bus": [4.68, 4.45, 5.35, 5.24, 5.28],
}


def api(method, path, **kw):
    r = requests.request(method, DIRECTUS_API_URL + path, headers=HEADERS, timeout=60, **kw)
    if not r.ok:
        raise RuntimeError(f"{method} {path} -> {r.status_code}: {r.text[:500]}")
    return r.json().get("data") if r.content else None


def exists(collection):
    r = requests.get(f"{DIRECTUS_API_URL}/collections/{collection}", headers=HEADERS, timeout=60)
    return r.ok


def field(name, type_, interface="input", schema=None, **meta):
    return {"field": name, "type": type_, "meta": {"interface": interface, **meta}, "schema": schema or {}}


def dropdown(values):
    return {"choices": [{"text": v, "value": v} for v in values]}


def ensure_schema(write):
    if not exists(MODES_COLLECTION):
        log.info("create collection %s", MODES_COLLECTION)
        if write:
            api("POST", "/collections", json={
                "collection": MODES_COLLECTION,
                "meta": {"icon": "directions_bus", "sort_field": "sort", "display_template": "{{key}}",
                         "note": "Public transport modes: label per language, vehicle shape the charts draw, colour"},
                "schema": {},
                "fields": [
                    {"field": "key", "type": "string", "meta": {"interface": "input"},
                     "schema": {"is_primary_key": True, "length": 64}},
                    field("label", "json", "input-code", options={"language": "json"},
                          note='{"de": "...", "en": "..."}'),
                    field("vehicle", "string", "select-dropdown", options=dropdown(VEHICLES)),
                    field("color", "string", "select-color"),
                    field("sort", "integer", hidden=True),
                ],
            })
    if not exists(DATA_COLLECTION):
        log.info("create collection %s", DATA_COLLECTION)
        if write:
            api("POST", "/collections", json={
                "collection": DATA_COLLECTION,
                "meta": {"icon": "train", "note": "Public transport supply per region, year and mode (e.g. seat-km)"},
                "schema": {},
                "fields": [
                    {"field": "id", "type": "integer", "meta": {"hidden": True},
                     "schema": {"is_primary_key": True, "has_auto_increment": True}},
                    field("year", "integer"),
                    field("value", "float", note="absolute value, e.g. seat-km (not millions)"),
                    field("type", "string", "select-dropdown",
                          options=dropdown(["seat_km", "vehicle_km", "passenger_km"])),
                    field("operator", "string"),
                    field("source", "string"),
                    field("source_link", "string"),
                    field("update", "date", "datetime"),
                ],
            })
            for name, related in (("region", "regions"), ("mode", MODES_COLLECTION)):
                api("POST", f"/fields/{DATA_COLLECTION}", json={
                    "field": name,
                    "type": "uuid" if related == "regions" else "string",
                    "meta": {"interface": "select-dropdown-m2o", "special": ["m2o"]},
                    "schema": {},
                })
                api("POST", "/relations", json={
                    "collection": DATA_COLLECTION, "field": name, "related_collection": related,
                    "schema": {"on_delete": "SET NULL"},
                })
    for collection in (MODES_COLLECTION, DATA_COLLECTION):
        perms = api("GET", "/permissions", params={
            "filter[collection][_eq]": collection, "filter[policy][_eq]": PUBLIC_POLICY,
            "filter[action][_eq]": "read"})
        if not perms:
            log.info("grant public read on %s", collection)
            if write:
                api("POST", "/permissions", json={
                    "collection": collection, "action": "read", "fields": ["*"], "policy": PUBLIC_POLICY})


def sync_modes(write):
    current = {m["key"]: m for m in api("GET", f"/items/{MODES_COLLECTION}", params={"limit": -1})} \
        if exists(MODES_COLLECTION) else {}
    for key, de, en, vehicle, color, sort in MODES:
        want = {"key": key, "label": {"de": de, "en": en}, "vehicle": vehicle, "color": color, "sort": sort}
        have = current.get(key)
        if have is None:
            log.info("mode %s: create", key)
            if write:
                api("POST", f"/items/{MODES_COLLECTION}", json=want)
        elif any(have.get(k) != v for k, v in want.items()):
            log.info("mode %s: update", key)
            if write:
                api("PATCH", f"/items/{MODES_COLLECTION}/{key}", json=want)


def sync_values(write, scale):
    current = []
    if exists(DATA_COLLECTION):
        current = api("GET", f"/items/{DATA_COLLECTION}", params={
            "limit": -1, "filter[region][_eq]": METRO_ID, "filter[operator][_eq]": OPERATOR,
            "filter[type][_eq]": TYPE})
    index = {(r["year"], r["mode"]): r for r in current}
    created = updated = 0
    for mode, values in VALUES.items():
        for year, v in zip(YEARS, values):
            value = round(v * scale)
            row = index.get((year, mode))
            if row is None:
                created += 1
                if write:
                    api("POST", f"/items/{DATA_COLLECTION}", json={
                        "region": METRO_ID, "year": year, "mode": mode, "type": TYPE, "value": value,
                        "operator": OPERATOR, "source": SOURCE, "update": date.today().isoformat()})
            elif row["value"] != value:
                updated += 1
                log.info("%s %d: %s -> %s", mode, year, row["value"], value)
                if write:
                    api("PATCH", f"/items/{DATA_COLLECTION}/{row['id']}", json={
                        "value": value, "update": date.today().isoformat()})
    log.info("values: %d to create, %d to update%s", created, updated, "" if write else " (dry-run)")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--write", action="store_true", help="apply changes (default: dry-run)")
    parser.add_argument("--scale", type=float, default=1e6, help="factor from the source unit to seat-km")
    args = parser.parse_args()
    ensure_schema(args.write)
    sync_modes(args.write)
    sync_values(args.write, args.scale)


if __name__ == "__main__":
    main()
