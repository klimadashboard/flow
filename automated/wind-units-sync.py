"""
Wind unit sync: Goal100 corrected data merged with the daily MaStR export.

Goal100 (https://doi.org/10.5281/zenodo.17592700) publishes a corrected copy of the
MaStR wind units every few months. Every Goal100 row carries its MaStR unit number,
so both sources join on that ID. Between Goal100 releases, this script keeps the
table current with the MaStR bulk export that marktstammdatenregister-daily-sync.py
loads into the open-mastr SQLite database every night. When Goal100 publishes a new
release, its corrections take over again automatically.

Which source wins, per field (based on a comparison of the Goal100 2026-02-19
release with the MaStR export of 2026-11-10):

  status, commissioning date, shutdown date,
  planned commissioning date                  MaStR. Goal100 does not correct these;
                                              all differences were MaStR updates made
                                              after the release.
  approval date, application date             Goal100. It keeps the original approval
                                              date (MaStR operators overwrite it) and
                                              uses state permit registries.
  power, hub height, rotor, coordinates       Goal100 for units already built (Manske
                                              2025 corrections), MaStR for units that
                                              were still planned at the Goal100 release
                                              (their specs and sites keep changing; all
                                              differences there were later MaStR edits).
  municipality / district / state / AGS       Goal100 (corrected from coordinates),
                                              unless the coordinates came from MaStR
                                              and moved more than 100 m.

Units only in MaStR (registered after the Goal100 release) are taken from MaStR with
the same scope as Goal100 (net power >= 100 kW). Their approval date is kept as first
seen, so later MaStR overwrites don't move the unit between years (the same idea as
Goal100's original dates). Units only in Goal100 that MaStR no longer has (deleted
registrations) are dropped.

Every row gets `source`: "goal100" (Goal100 values only), "goal100+mastr" (Goal100
row with newer MaStR values) or "mastr" (not in Goal100 yet).

Invoked by marktstammdatenregister-daily-sync.py (which loads the "wind" and "permit"
MaStR tables), or run standalone against the existing SQLite database.

Usage:
    python wind-units-sync.py                 # dry run: merge, compare with Directus, write report
    python wind-units-sync.py --apply         # also write the changes to Directus
    python wind-units-sync.py --apply --ensure-fields   # create missing Directus fields first
    python wind-units-sync.py --goal100-csv path.csv    # use a local Goal100 CSV instead of Zenodo

The daily sync runs it with --apply (and --skip-download, which is accepted and ignored).
"""

import argparse
import io
import math
import os
import sys
import time
import zipfile
from datetime import date, datetime
from pathlib import Path

import pandas as pd
import requests
from dotenv import load_dotenv
from pyproj import Transformer
from sqlalchemy import create_engine

try:
    from slack_logger import slack_log
except ImportError:
    def slack_log(msg, level="INFO"):
        print(f"[SLACK {level}] {msg}")

load_dotenv()

HERE = Path(__file__).resolve().parent
CACHE_DIR = HERE / ".cache" / "goal100"
REPORT_DIR = HERE / ".cache" / "wind-sync"

DIRECTUS_URL = (os.getenv("DIRECTUS_API_URL") or "").rstrip("/")
DIRECTUS_TOKEN = os.getenv("DIRECTUS_API_TOKEN")
HEADERS = {"Authorization": f"Bearer {DIRECTUS_TOKEN}", "Content-Type": "application/json"}
TABLE = "energy_wind_units"
BATCH_SIZE = int(os.getenv("DIRECTUS_BATCH_SIZE", 500))

MASTR_DB = os.getenv(
    "MASTR_SQLITE_PATH", str(Path.home() / ".open-MaStR" / "data" / "sqlite" / "open-mastr.db")
)
GOAL100_CONCEPT_RECORD = "17592700"
ZENODO_API = "https://zenodo.org/api/records"

# Goal100 only lists units from 100 kW up; keep the MaStR-only units in the same scope.
MIN_NET_POWER_KW = 100.0
# Coordinates further apart than this count as "moved".
MOVED_METERS = 100.0
# Refuse to write if more than this share of the current table would be deleted.
MAX_DELETE_SHARE = 0.05
# Refuse to run on a MaStR export older than this (the daily sync failed for a while).
MAX_MASTR_AGE_DAYS = int(os.getenv("WIND_MAX_MASTR_AGE_DAYS", 7))

STATUS_CODES = {
    "In Betrieb": "35",
    "In Planung": "31",
    "In Realisierung": "31",  # Goal100's name for MaStR "In Planung"
    "Vorübergehend stillgelegt": "37",
    "Endgültig stillgelegt": "38",
}
PLANNED = "31"

# Region owner mapping: unit IDs per region owner UUID
REGION_OWNER_MAP = {
    # Stadtwerke Stuttgart
    "dd4fd7ac-aa2b-4762-8902-1be6ef2fcdb2": {
        "SEE920284488199", "SEE996908093841", "SEE938927894269", "SEE965762012312",
        "SEE983057620462", "SEE995842886410", "SEE946197232964", "SEE967983876582",
        "SEE998885409684", "SEE961906592917", "SEE900831369416", "SEE942807556642",
        "SEE909415974497", "SEE932544425592",
    },
}
REGION_OWNER = {uid: owner for owner, ids in REGION_OWNER_MAP.items() for uid in ids}

# Fields this script writes. Those marked new are not in the original Goal100 import.
FIELDS = {
    "name": "string",
    "status": "string",
    "commissioning_date": "date",
    "planned_commissioning_date": "date",  # new
    "approval_date": "date",  # new
    "application_date": "date",  # new
    "shutdown_date": "date",
    "last_update": "date",
    "power_kw": "float",
    "net_power_kw": "float",
    "height": "float",
    "rotor_diameter": "float",
    "federal_state": "string",
    "district": "string",
    "municipality": "string",
    "region": "string",
    "region_owner": "uuid",
    "country": "string",
    "lat": "float",
    "lon": "float",
    "offshore": "boolean",  # new
    "source": "string",  # new
}
NEW_FIELDS = ["planned_commissioning_date", "approval_date", "application_date", "offshore", "source"]

to_wgs84 = Transformer.from_crs("EPSG:25832", "EPSG:4326", always_xy=True)


def log(msg, level="INFO"):
    print(f"{datetime.now():%Y-%m-%d %H:%M:%S} [wind-sync] {level}: {msg}", flush=True)


# ---------------------------------------------------------------------------
# Small value helpers
# ---------------------------------------------------------------------------

def is_missing(v):
    return v is None or (isinstance(v, float) and math.isnan(v)) or (isinstance(v, str) and not v.strip()) or v is pd.NaT


def as_date(v):
    if is_missing(v):
        return None
    s = str(v).strip()[:10]
    try:
        return datetime.strptime(s, "%Y-%m-%d").strftime("%Y-%m-%d")
    except ValueError:
        return None


def as_float(v):
    if is_missing(v):
        return None
    try:
        f = float(str(v).replace(",", "."))
    except ValueError:
        return None
    return None if math.isnan(f) else f


def as_str(v):
    return None if is_missing(v) else str(v).strip() or None


def as_ags(v):
    s = as_str(v)
    if not s:
        return None
    s = s.split(".")[0]
    return s.zfill(8) if s.isdigit() else None


def first(*values):
    for v in values:
        if not is_missing(v):
            return v
    return None


def distance_m(lat1, lon1, lat2, lon2):
    if None in (lat1, lon1, lat2, lon2):
        return math.inf
    dy = (lat1 - lat2) * 111_320
    dx = (lon1 - lon2) * 111_320 * math.cos(math.radians((lat1 + lat2) / 2))
    return math.hypot(dx, dy)


def plausible_coords(lat, lon):
    # Germany including its North Sea and Baltic EEZ
    return lat is not None and lon is not None and 47.0 <= lat <= 56.0 and 3.0 <= lon <= 15.5


# ---------------------------------------------------------------------------
# Goal100
# ---------------------------------------------------------------------------

def latest_goal100_release():
    r = requests.get(f"{ZENODO_API}/{GOAL100_CONCEPT_RECORD}/versions/latest", timeout=60)
    r.raise_for_status()
    rec = r.json()
    files = [f for f in rec["files"] if f["key"].lower().endswith((".zip", ".csv"))]
    if not files:
        raise RuntimeError(f"Goal100 record {rec['id']} has no zip/csv file")
    return rec["metadata"]["publication_date"], rec["metadata"].get("version"), files[0]


def load_goal100(local_csv=None):
    """Return (dataframe, release date as YYYY-MM-DD)."""
    if local_csv:
        path = Path(local_csv)
        # Filenames end in _YYYY_MM_DD.csv
        stamp = "-".join(path.stem.split("_")[-3:])
        release = as_date(stamp)
        if not release:
            raise RuntimeError(f"Cannot read the release date from {path.name}")
        return pd.read_csv(path, dtype=str), release

    release, version, f = latest_goal100_release()
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    target = CACHE_DIR / f["key"]
    if not target.exists():
        log(f"Downloading Goal100 release {version} ({release}): {f['key']}")
        r = requests.get(f["links"]["self"], timeout=300)
        r.raise_for_status()
        if f.get("checksum", "").startswith("md5:"):
            import hashlib
            if hashlib.md5(r.content).hexdigest() != f["checksum"][4:]:
                raise RuntimeError(f"Checksum mismatch for {f['key']}")
        target.write_bytes(r.content)
        # Keep only the current release in the cache
        for old in CACHE_DIR.iterdir():
            if old != target:
                old.unlink()
    else:
        log(f"Goal100 release {version} ({release}) already cached")

    if target.suffix.lower() == ".csv":
        return pd.read_csv(target, dtype=str), release
    with zipfile.ZipFile(target) as zf:
        names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not names:
            raise RuntimeError(f"No CSV in {target.name}")
        with zf.open(names[0]) as fh:
            return pd.read_csv(io.TextIOWrapper(fh, encoding="utf-8"), dtype=str), release


def goal100_record(row):
    uid = as_str(row.get("einheit_mastr_nummer"))
    # The projected coordinates are the precise ones (lat_y/lon_x are rounded)
    lat = lon = None
    x, y = as_float(row.get("x_25832")), as_float(row.get("y_25832"))
    if x is not None and y is not None:
        lon, lat = to_wgs84.transform(x, y)
    power = as_float(row.get("nettonennleistung"))
    return {
        "id": uid,
        "name": as_str(row.get("name_windpark")),
        "status": STATUS_CODES.get(as_str(row.get("einheit_betriebsstatus")) or "", "0"),
        "commissioning_date": as_date(row.get("datum_inbetriebnahme")),
        "planned_commissioning_date": None,
        "approval_date": as_date(row.get("datum_genehmigung")),
        "application_date": as_date(row.get("datum_antrag")),
        "shutdown_date": as_date(row.get("datum_endgueltige_stilllegung")),
        "power_kw": power,
        "net_power_kw": power,
        "height": as_float(row.get("nabenhoehe")),
        "rotor_diameter": as_float(row.get("rotordurchmesser")),
        "federal_state": as_str(row.get("bundesland")),
        "district": as_str(row.get("landkreis")),
        "municipality": as_str(row.get("gemeinde")),
        "region": as_ags(row.get("ags_gemeinde")),
        "lat": lat,
        "lon": lon,
        "offshore": as_str(row.get("wind_an_land_oder_auf_see")) == "Windkraft auf See",
    }


# ---------------------------------------------------------------------------
# MaStR (open-mastr SQLite)
# ---------------------------------------------------------------------------

MASTR_SQL = """
SELECT w.EinheitMastrNummer, w.NameWindpark, w.NameStromerzeugungseinheit,
       w.EinheitBetriebsstatus, w.Inbetriebnahmedatum, w.GeplantesInbetriebnahmedatum,
       w.DatumEndgueltigeStilllegung, w.DatumLetzteAktualisierung, w.DatumDownload,
       w.Bruttoleistung, w.Nettonennleistung, w.Nabenhoehe, w.Rotordurchmesser,
       w.Bundesland, w.Landkreis, w.Gemeinde, w.Gemeindeschluessel,
       w.Breitengrad, w.Laengengrad, w.WindAnLandOderAufSee,
       p.Datum AS GenehmigungDatum, p.DatumAntragstellung
FROM wind_extended w
LEFT JOIN permit p ON p.GenMastrNummer = w.GenMastrNummer
"""


def load_mastr():
    if not Path(MASTR_DB).exists():
        raise RuntimeError(f"open-mastr database not found at {MASTR_DB}")
    engine = create_engine(f"sqlite:///{MASTR_DB}")
    df = pd.read_sql(MASTR_SQL, engine)
    if df.empty:
        raise RuntimeError("wind_extended is empty: was the MaStR 'wind' data downloaded?")
    export_date = as_date(df["DatumDownload"].dropna().max())
    return df, export_date


def mastr_record(row):
    return {
        "id": as_str(row["EinheitMastrNummer"]),
        "name": as_str(first(row["NameWindpark"], row["NameStromerzeugungseinheit"])),
        "status": STATUS_CODES.get(as_str(row["EinheitBetriebsstatus"]) or "", "0"),
        "commissioning_date": as_date(row["Inbetriebnahmedatum"]),
        "planned_commissioning_date": as_date(row["GeplantesInbetriebnahmedatum"]),
        "approval_date": as_date(row["GenehmigungDatum"]),
        "application_date": as_date(row["DatumAntragstellung"]),
        "shutdown_date": as_date(row["DatumEndgueltigeStilllegung"]),
        "last_update": as_date(row["DatumLetzteAktualisierung"]),
        "power_kw": as_float(row["Bruttoleistung"]),
        "net_power_kw": as_float(row["Nettonennleistung"]),
        "height": as_float(row["Nabenhoehe"]),
        "rotor_diameter": as_float(row["Rotordurchmesser"]),
        "federal_state": as_str(row["Bundesland"]),
        "district": as_str(row["Landkreis"]),
        "municipality": as_str(row["Gemeinde"]),
        "region": as_ags(row["Gemeindeschluessel"]),
        "lat": as_float(row["Breitengrad"]),
        "lon": as_float(row["Laengengrad"]),
        "offshore": as_str(row["WindAnLandOderAufSee"]) == "Windkraft auf See",
    }


# ---------------------------------------------------------------------------
# Merge
# ---------------------------------------------------------------------------

TECH_FIELDS = ["power_kw", "net_power_kw", "height", "rotor_diameter"]
ADMIN_FIELDS = ["federal_state", "district", "municipality", "region"]
LIFECYCLE_FIELDS = ["status", "commissioning_date", "planned_commissioning_date", "shutdown_date"]


def merge_unit(g, m, existing):
    """Merge one unit. g / m are the Goal100 / MaStR records (either may be None)."""
    if m is None:
        return dict(g, source="goal100", last_update=None)

    if g is None:
        rec = dict(m, source="mastr")
        # Keep the approval date as first seen (MaStR operators overwrite it later),
        # as long as the unit is not yet covered by Goal100.
        if existing and existing.get("source") == "mastr" and existing.get("approval_date"):
            rec["approval_date"] = existing["approval_date"]
        return rec

    rec = dict(g)
    for f in LIFECYCLE_FIELDS:
        rec[f] = m[f]
    rec["approval_date"] = g["approval_date"] or m["approval_date"]
    rec["application_date"] = g["application_date"] or m["application_date"]
    rec["last_update"] = m["last_update"]
    rec["name"] = g["name"] or m["name"]

    # Units still planned at the Goal100 release: their specs and site keep changing.
    if g["status"] == PLANNED:
        for f in TECH_FIELDS:
            if m[f] is not None:
                rec[f] = m[f]
        if plausible_coords(m["lat"], m["lon"]):
            moved = distance_m(g["lat"], g["lon"], m["lat"], m["lon"]) > MOVED_METERS
            rec["lat"], rec["lon"] = m["lat"], m["lon"]
            if moved and m["region"]:
                for f in ADMIN_FIELDS:
                    rec[f] = m[f]
    else:
        # Built units: Goal100's (Manske) specs stand; gross power is not in Goal100.
        rec["power_kw"] = g["net_power_kw"]

    rec["source"] = "goal100+mastr" if any(rec.get(f) != g.get(f) for f in FIELDS if f in g and f != "last_update") else "goal100"
    return rec


def build(goal100_df, mastr_df, existing):
    goal = {}
    for row in goal100_df.to_dict("records"):
        r = goal100_record(row)
        if r["id"] and r["id"].startswith("SEE"):
            goal[r["id"]] = r
    mastr = {}
    for row in mastr_df.to_dict("records"):
        r = mastr_record(row)
        if r["id"]:
            mastr[r["id"]] = r

    stats = {"goal100": len(goal), "mastr": len(mastr)}
    merged, skipped, dropped = [], [], []
    for uid in sorted(set(goal) | set(mastr)):
        g, m = goal.get(uid), mastr.get(uid)
        if g is None and (m["net_power_kw"] or 0) < MIN_NET_POWER_KW:
            continue  # small wind, outside the Goal100 scope
        if m is None:
            dropped.append(g)  # registration deleted from MaStR since the Goal100 release
            continue
        rec = merge_unit(g, m, existing.get(uid))
        if not plausible_coords(rec["lat"], rec["lon"]):
            skipped.append((uid, "no plausible coordinates"))
            continue
        if not rec["net_power_kw"] or rec["net_power_kw"] <= 0:
            skipped.append((uid, "no net power"))
            continue
        rec["country"] = "DE"
        rec["region_owner"] = REGION_OWNER.get(uid)
        merged.append({k: rec.get(k) for k in ["id", *FIELDS]})
    stats.update(merged=len(merged), skipped=len(skipped), dropped=len(dropped))
    return merged, skipped, dropped, stats


# ---------------------------------------------------------------------------
# Directus
# ---------------------------------------------------------------------------

def directus(method, path, **kw):
    for attempt in range(4):
        try:
            r = requests.request(method, f"{DIRECTUS_URL}{path}", headers=HEADERS, timeout=180, **kw)
        except requests.RequestException:
            if attempt == 3:
                raise
            time.sleep(2 ** attempt)
            continue
        if r.status_code >= 500 and attempt < 3:
            time.sleep(2 ** attempt)
            continue
        if r.status_code >= 400:
            raise RuntimeError(f"{method} {path}: {r.status_code} {r.text[:300]}")
        return r.json() if r.content else None


def existing_fields():
    return {f["field"] for f in directus("GET", f"/fields/{TABLE}")["data"]}


def ensure_fields(present):
    for name in NEW_FIELDS:
        if name in present:
            continue
        log(f"Creating Directus field {TABLE}.{name} ({FIELDS[name]})")
        directus("POST", f"/fields/{TABLE}", json={
            "field": name, "type": FIELDS[name], "schema": {"is_nullable": True},
            "meta": {"readonly": True, "note": "Set by wind-units-sync.py (flow)"},
        })


def fetch_existing(fields):
    rows, offset, page = {}, 0, 10000
    while True:
        data = directus("GET", f"/items/{TABLE}", params={
            "fields": ",".join(["id", *fields]), "limit": page, "offset": offset,
        })["data"]
        for d in data:
            rows[d["id"]] = d
        if len(data) < page:
            return rows
        offset += page


def normalize(field, v):
    if is_missing(v):
        return None
    kind = FIELDS.get(field)
    if kind == "date":
        return str(v)[:10]
    if kind == "float":
        return float(v)
    if kind == "boolean":
        return bool(v)
    return str(v)


def differs(field, a, b):
    a, b = normalize(field, a), normalize(field, b)
    if isinstance(a, float) and isinstance(b, float):
        # The table stores single-precision floats (~7 digits); 2e-5 degrees is ~2 m
        return abs(a - b) > (2e-5 if field in ("lat", "lon") else 1e-3)
    return a != b


def diff(records, existing, fields):
    inserts, updates = [], []
    for rec in records:
        payload = {k: v for k, v in rec.items() if k == "id" or k in fields}
        old = existing.get(rec["id"])
        if old is None:
            inserts.append(payload)
            continue
        changed = {k: v for k, v in payload.items() if k != "id" and differs(k, v, old.get(k))}
        if changed:
            updates.append({"id": rec["id"], **changed})
    deletes = sorted(set(existing) - {r["id"] for r in records})
    return inserts, updates, deletes


def write(inserts, updates, deletes):
    for i in range(0, len(deletes), BATCH_SIZE):
        directus("DELETE", f"/items/{TABLE}", json=deletes[i:i + BATCH_SIZE])
    for i in range(0, len(inserts), BATCH_SIZE):
        directus("POST", f"/items/{TABLE}", json=inserts[i:i + BATCH_SIZE])
    # A list of {id, ...changed fields} updates each item with its own values
    for i in range(0, len(updates), BATCH_SIZE):
        directus("PATCH", f"/items/{TABLE}", json=updates[i:i + BATCH_SIZE])


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

def summarize(records, label):
    df = pd.DataFrame(records)
    if df.empty:
        return f"{label}: none"
    gw = df.groupby("status")["net_power_kw"].agg(["count", "sum"])
    parts = [f"{s}: {int(r['count'])} ({r['sum'] / 1e6:.1f} GW)" for s, r in gw.iterrows()]
    return f"{label}: " + ", ".join(parts)


def write_report(merged, inserts, updates, deletes, skipped, dropped, existing):
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d-%H%M")
    path = REPORT_DIR / f"report-{stamp}.csv"
    rows = []
    for r in inserts:
        rows.append({"id": r["id"], "action": "insert", "fields": ""})
    for u in updates:
        rows.append({"id": u["id"], "action": "update", "fields": ";".join(
            f"{k}: {existing[u['id']].get(k)} -> {v}" for k, v in u.items() if k != "id")})
    for uid in deletes:
        rows.append({"id": uid, "action": "delete", "fields": ""})
    for uid, reason in skipped:
        rows.append({"id": uid, "action": "skipped", "fields": reason})
    for g in dropped:
        rows.append({"id": g["id"], "action": "not in MaStR any more", "fields": g.get("name") or ""})
    pd.DataFrame(rows).to_csv(path, index=False)
    return path


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="write the changes to Directus")
    ap.add_argument("--ensure-fields", action="store_true", help="create missing Directus fields")
    ap.add_argument("--goal100-csv", help="local Goal100 CSV instead of the latest Zenodo release")
    ap.add_argument("--force", action="store_true", help="skip the safety checks")
    # Accepted for marktstammdatenregister-daily-sync.py, which passes these to every subscript
    ap.add_argument("--skip-download", action="store_true", help=argparse.SUPPRESS)
    ap.add_argument("--full", action="store_true", help=argparse.SUPPRESS)
    ap.add_argument("--rebuild", action="store_true", help=argparse.SUPPRESS)
    args = ap.parse_args()

    start = time.time()
    goal100_df, goal100_release = load_goal100(args.goal100_csv)
    mastr_df, mastr_export = load_mastr()
    log(f"Goal100 release {goal100_release}: {len(goal100_df)} units; MaStR export {mastr_export}: {len(mastr_df)} units")

    if not args.force:
        age = (date.today() - date.fromisoformat(mastr_export)).days
        if age > MAX_MASTR_AGE_DAYS:
            raise RuntimeError(f"MaStR export is {age} days old (limit {MAX_MASTR_AGE_DAYS}); is the daily MaStR sync running?")
        if mastr_export < goal100_release:
            raise RuntimeError(f"MaStR export {mastr_export} is older than Goal100 release {goal100_release}")

    present = existing_fields()
    if args.ensure_fields and args.apply:
        ensure_fields(present)
        present = existing_fields()
    missing = [f for f in FIELDS if f not in present]
    if missing:
        log(f"Directus has no field(s) {', '.join(missing)}; they are not written (use --ensure-fields)", level="WARNING")
    fields = [f for f in FIELDS if f in present]

    existing = fetch_existing(fields)
    merged, skipped, dropped, stats = build(goal100_df, mastr_df, existing)
    inserts, updates, deletes = diff(merged, existing, fields)

    sources = pd.Series([r["source"] for r in merged]).value_counts().to_dict()
    log(f"Merged {stats['merged']} units (sources: {sources}); skipped {stats['skipped']}; "
        f"{stats['dropped']} Goal100 units no longer in MaStR")
    log(summarize(merged, "Merged by status"))
    log(f"Directus has {len(existing)} units: {len(inserts)} to insert, {len(updates)} to update, {len(deletes)} to delete")
    changed_fields = pd.Series([k for u in updates for k in u if k != "id"]).value_counts().to_dict()
    log(f"Updated fields: {changed_fields}")
    report = write_report(merged, inserts, updates, deletes, skipped, dropped, existing)
    log(f"Report: {report}")

    if not args.force and existing and len(deletes) > MAX_DELETE_SHARE * len(existing):
        raise RuntimeError(f"{len(deletes)} of {len(existing)} units would be deleted; aborting (use --force)")

    if not args.apply:
        log("Dry run, nothing written. Use --apply to write.")
        return stats

    write(inserts, updates, deletes)
    duration = round(time.time() - start)
    slack_log(
        f"Wind-Sync (Goal100 {goal100_release} + MaStR {mastr_export}) in {duration}s\n"
        f"- Einheiten: {stats['merged']} ({', '.join(f'{k}: {v}' for k, v in sources.items())})\n"
        f"- Eingefuegt: {len(inserts)}, aktualisiert: {len(updates)}, geloescht: {len(deletes)}\n"
        f"- Nicht mehr im MaStR: {stats['dropped']}, uebersprungen: {stats['skipped']}",
        level="SUCCESS",
    )
    return stats


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        log(f"Error: {e}", level="ERROR")
        if "--apply" in sys.argv:
            slack_log(f"Fehler beim Wind-Sync (Goal100 + MaStR): {e}", level="ERROR")
        sys.exit(1)
