"""
Gas storage fill levels for Austria and Germany from AGSI+ (Gas Infrastructure Europe),
country aggregates per gas day, into the Directus collection `gas_storage`.

Country aggregates cover every storage facility on the country's territory. For Austria
that includes Haidach and 7Fields (connected to the German grid); this matches what the
Austrian government communicates on energie.gv.at (e.g. "Anfang Dezember 2026: 59,5 TWh
bzw. 59,3 Prozent"), which uses AGSI as its source. The strategic gas reserve (20 TWh) is
part of the Austrian total, not reported separately.

Fields per row: country (AT/DE), date (gas day start), gas_in_storage (TWh),
working_gas_volume (TWh), full (%), trend (percentage points vs previous day),
injection / withdrawal (GWh/d), status (C confirmed, E estimated, N no data).

AGSI requires a free API key (register at https://agsi.gie.eu/account), set as
AGSI_API_KEY in /home/.env.

Usage:
  python3 automated/gas-storage-agsi.py --setup     # once: create collection, fields, public read
  python3 automated/gas-storage-agsi.py --full      # backfill since 2011
  python3 automated/gas-storage-agsi.py             # daily: last REFRESH_DAYS days
Cron (daily, AGSI publishes at 18:00 CET and revises the previous days):
  30 19 * * * python3 /home/automated/gas-storage-agsi.py >> /var/log/gas-storage-agsi.log 2>&1
Exits 1 if fetching or any Directus write fails.
"""
import argparse
import datetime as dt
import os
import sys
import time

import requests
from dotenv import load_dotenv

from slack_logger import slack_log

load_dotenv()

API_URL = os.getenv("DIRECTUS_API_URL")
API_TOKEN = os.getenv("DIRECTUS_API_TOKEN")
AGSI_KEY = os.getenv("AGSI_API_KEY")
HEADERS = {"Authorization": f"Bearer {API_TOKEN}", "Content-Type": "application/json"}

AGSI = "https://agsi.gie.eu/api"
COUNTRIES = ["AT", "DE"]
COLLECTION = "gas_storage"
FULL_START = dt.date(2011, 1, 1)
REFRESH_DAYS = 30
FIELDS = {
    "gas_in_storage": "gasInStorage",
    "working_gas_volume": "workingGasVolume",
    "full": "full",
    "trend": "trend",
    "injection": "injection",
    "withdrawal": "withdrawal",
}


def num(v):
    try:
        return round(float(v), 4)
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------- setup

def setup():
    """Create the collection, its fields and public read access (needs an admin token)."""
    r = requests.get(f"{API_URL}/collections/{COLLECTION}", headers=HEADERS)
    if r.status_code == 200:
        print(f"Collection {COLLECTION} exists already.")
    else:
        float_field = lambda name, note: {
            "field": name, "type": "float",
            "meta": {"note": note, "interface": "input"}, "schema": {"is_nullable": True}}
        body = {
            "collection": COLLECTION,
            "meta": {"icon": "propane_tank", "note": "AGSI+ gas storage, country aggregates per gas day (automated/gas-storage-agsi.py)"},
            "schema": {},
            "fields": [
                {"field": "id", "type": "integer", "meta": {"hidden": True, "readonly": True},
                 "schema": {"is_primary_key": True, "has_auto_increment": True}},
                {"field": "country", "type": "string", "meta": {"note": "ISO code, AT / DE", "interface": "input"},
                 "schema": {"is_nullable": False, "max_length": 2}},
                {"field": "date", "type": "date", "meta": {"note": "Gas day start", "interface": "datetime"},
                 "schema": {"is_nullable": False}},
                float_field("gas_in_storage", "TWh"),
                float_field("working_gas_volume", "TWh"),
                float_field("full", "% of working gas volume"),
                float_field("trend", "percentage points vs previous gas day"),
                float_field("injection", "GWh/d"),
                float_field("withdrawal", "GWh/d"),
                {"field": "status", "type": "string", "meta": {"note": "C confirmed, E estimated, N no data", "interface": "input"},
                 "schema": {"is_nullable": True, "max_length": 1}},
            ],
        }
        r = requests.post(f"{API_URL}/collections", headers=HEADERS, json=body)
        if r.status_code not in (200, 204):
            sys.exit(f"Creating collection failed: {r.status_code} {r.text}")
        print(f"Collection {COLLECTION} created.")

    # Public read access (charts read Directus without a token)
    pol = requests.get(f"{API_URL}/policies", headers=HEADERS,
                       params={"filter[name][_icontains]": "public", "fields": "id,name"}).json().get("data", [])
    if not pol:
        sys.exit("No public policy found – grant read on gas_storage by hand.")
    policy_id = pol[0]["id"]
    existing = requests.get(f"{API_URL}/permissions", headers=HEADERS, params={
        "filter[policy][_eq]": policy_id, "filter[collection][_eq]": COLLECTION,
        "filter[action][_eq]": "read"}).json().get("data", [])
    if existing:
        print("Public read permission exists already.")
        return
    r = requests.post(f"{API_URL}/permissions", headers=HEADERS, json={
        "policy": policy_id, "collection": COLLECTION, "action": "read", "fields": ["*"],
        "permissions": {}, "validation": {}})
    if r.status_code not in (200, 204):
        sys.exit(f"Granting public read failed: {r.status_code} {r.text}")
    print(f"Public read granted ({pol[0]['name']}).")


# ---------------------------------------------------------------- sync

def fetch_agsi(country, start, end):
    rows, page, last = [], 1, 1
    while page <= last:
        for attempt in range(4):
            try:
                r = requests.get(AGSI, headers={"x-key": AGSI_KEY}, timeout=60, params={
                    "country": country, "from": start.isoformat(), "to": end.isoformat(),
                    "size": 300, "page": page})
                r.raise_for_status()
                payload = r.json()
                break
            except requests.RequestException:
                if attempt == 3:
                    raise
                time.sleep(5)
        if payload.get("error"):
            raise RuntimeError(f"AGSI {country}: {payload.get('message')}")
        last = payload.get("last_page") or 1
        rows += payload.get("data", [])
        page += 1
        time.sleep(1)  # AGSI asks for at most 60 calls/min
    out = {}
    for d in rows:
        day = d.get("gasDayStart")
        if not day:
            continue
        rec = {"country": country, "date": day, "status": (d.get("status") or None)}
        for ours, theirs in FIELDS.items():
            rec[ours] = num(d.get(theirs))
        if rec["gas_in_storage"] is None and rec["full"] is None:
            continue
        out[day] = rec
    return out


def existing_rows(country, start):
    r = requests.get(f"{API_URL}/items/{COLLECTION}", headers=HEADERS, params={
        "filter[country][_eq]": country, "filter[date][_gte]": start.isoformat(),
        "fields": "id,date," + ",".join(FIELDS) + ",status", "limit": -1})
    r.raise_for_status()
    return {row["date"][:10]: row for row in r.json()["data"]}


def sync(full):
    end = dt.date.today()
    start = FULL_START if full else end - dt.timedelta(days=REFRESH_DAYS)
    summary, failed = [], 0
    for country in COUNTRIES:
        fetched = fetch_agsi(country, start, end)
        have = existing_rows(country, start)
        inserts, updates = [], []
        for day, rec in fetched.items():
            old = have.get(day)
            if not old:
                inserts.append(rec)
            elif any(old.get(k) != rec.get(k) for k in list(FIELDS) + ["status"]):
                updates.append({"id": old["id"], **{k: rec[k] for k in list(FIELDS) + ["status"]}})
        for i in range(0, len(inserts), 500):
            r = requests.post(f"{API_URL}/items/{COLLECTION}", headers=HEADERS, json=inserts[i:i + 500])
            if r.status_code not in (200, 204):
                failed += 1
                print(f"Insert {country} failed: {r.status_code} {r.text[:300]}")
        for i in range(0, len(updates), 200):
            r = requests.patch(f"{API_URL}/items/{COLLECTION}", headers=HEADERS, json=updates[i:i + 200])
            if r.status_code not in (200, 204):
                failed += 1
                print(f"Update {country} failed: {r.status_code} {r.text[:300]}")
        latest = fetched[max(fetched)] if fetched else None
        summary.append(f"{country}: {len(inserts)} neu, {len(updates)} aktualisiert"
                       + (f", {latest['date']}: {latest['full']} % / {latest['gas_in_storage']} TWh" if latest else ""))
        print(summary[-1])
    return summary, failed


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--setup", action="store_true", help="create collection + public read permission")
    ap.add_argument("--full", action="store_true", help="backfill since 2011")
    args = ap.parse_args()
    if args.setup:
        setup()
        return
    if not AGSI_KEY:
        sys.exit("AGSI_API_KEY missing in .env")
    try:
        summary, failed = sync(args.full)
    except Exception as e:
        slack_log(f"Gasspeicher-Sync (AGSI) fehlgeschlagen: {e}", level="ERROR")
        sys.exit(1)
    if failed:
        slack_log("Gasspeicher-Sync (AGSI): Schreiben in Directus fehlgeschlagen\n" + "\n".join(summary), level="ERROR")
        sys.exit(1)
    slack_log("Gasspeicher-Sync (AGSI)\n" + "\n".join(summary), level="SUCCESS")


if __name__ == "__main__":
    main()
