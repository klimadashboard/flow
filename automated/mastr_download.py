"""
Resumable MaStR bulk download.

open_mastr fetches every XML in the Gesamtdatenexport with one HTTP range
request and no retry, so a single "Connection reset by peer" from
download.marktstammdatenregister.de aborts the whole run (and its fallback
full download is usually reset right away too).

install() replaces open_mastr's download step with one that:
  * fetches the raw (compressed) bytes of each needed zip member into a
    staging directory, resuming with HTTP Range requests after a reset,
  * keeps the staged parts across retries and across runs on the same day,
  * builds the local zip only once every member is complete, so open_mastr
    never sees a truncated file.

The rest of open_mastr (zip validation, XML parsing, writing to sqlite) is
unchanged.
"""

import os
import shutil
import time
import zipfile
import zlib
from datetime import datetime
from pathlib import Path

import requests

from open_mastr.utils.constants import BULK_INCLUDE_TABLES_MAP
from open_mastr.utils.unzip_http import RemoteZipFile
from open_mastr.xml_download.utils_download_bulk import (
    USER_AGENT,
    check_download_completeness,
    gen_url,
)

STAGING_ROOT = Path.home() / ".open-MaStR" / "data" / "xml_parts"

REQUEST_ATTEMPTS = int(os.getenv("MASTR_REQUEST_ATTEMPTS", 12))
REQUEST_TIMEOUT = (30, 120)  # connect, read (seconds without data)
CHUNK = 1024 * 1024
LOCAL_HEADER_SIZE = 30  # fixed part of a zip local file header


def log(msg, level="INFO"):
    print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} [mastr-download] {level}: {msg}", flush=True)


def _backoff(attempt):
    return min(10 * 2 ** (attempt - 1), 300)  # 10, 20, 40, ... 300s


def _with_retry(what, fn):
    for attempt in range(1, REQUEST_ATTEMPTS + 1):
        try:
            return fn()
        except Exception as e:
            if attempt == REQUEST_ATTEMPTS:
                raise
            wait = _backoff(attempt)
            log(f"{what} failed ({attempt}/{REQUEST_ATTEMPTS}): {e}. Retrying in {wait}s...", "WARNING")
            time.sleep(wait)


def _resolve_url(bulk_date_string):
    """Same fallbacks as open_mastr: today, yesterday, previous/next MaStR version, Stichtag."""
    when = datetime.strptime(bulk_date_string, "%Y%m%d").timetuple()
    yesterday = time.localtime(time.mktime(when) - 24 * 60 * 60)
    candidates = [
        gen_url(when),
        gen_url(yesterday),
        gen_url(when, use_version="before"),
        gen_url(when, use_version="after"),
        gen_url(when, use_stichtag=True),
    ]

    def head(url):
        r = requests.head(url, headers={"User-Agent": USER_AGENT}, timeout=REQUEST_TIMEOUT, allow_redirects=True)
        if r.status_code not in (200, 404):
            r.raise_for_status()
        return r.status_code

    for url in candidates:
        if _with_retry(f"HEAD {url}", lambda: head(url)) == 200:
            return url
    raise RuntimeError(f"No MaStR export found for {bulk_date_string} (tried {candidates})")


def _wanted_members(names, bulk_data_list):
    wanted_prefixes = {f for d in bulk_data_list for f in BULK_INCLUDE_TABLES_MAP[d]}
    members = [n for n in names if n.lower().split("_")[0].split(".")[0] in wanted_prefixes]
    members += [n for n in names if n.lower() == "katalogwerte.xml"]
    return members


def _download_range(url, start, length, dest):
    """Download bytes [start, start+length) of url into dest, resuming after resets."""
    def fetch():
        have = dest.stat().st_size if dest.exists() else 0
        if have >= length:
            return
        headers = {"User-Agent": USER_AGENT, "Range": f"bytes={start + have}-{start + length - 1}"}
        with requests.get(url, headers=headers, stream=True, timeout=REQUEST_TIMEOUT) as r:
            if r.status_code != 206:
                raise RuntimeError(f"expected HTTP 206 for range request, got {r.status_code}")
            with open(dest, "ab") as f:
                for chunk in r.iter_content(chunk_size=CHUNK):
                    f.write(chunk)
        have = dest.stat().st_size
        if have < length:
            raise ConnectionError(f"connection closed early ({have}/{length} bytes)")

    _with_retry(f"Download of {dest.name}", fetch)
    if dest.stat().st_size != length:
        raise RuntimeError(f"{dest.name}: got {dest.stat().st_size} bytes, expected {length}")


def _stage_member(url, info, staging_dir):
    """Fetch the compressed data of one zip member into staging_dir/<name>.raw."""
    dest = staging_dir / f"{info.filename}.raw"
    if dest.exists() and dest.stat().st_size == info.compress_size:
        return dest
    if dest.exists() and dest.stat().st_size > info.compress_size:
        dest.unlink()

    # The local header's filename/extra lengths can differ from the central
    # directory's, so read it to find where the compressed data starts.
    hdr = staging_dir / f"{info.filename}.hdr"
    hdr.unlink(missing_ok=True)
    _download_range(url, info.header_offset, LOCAL_HEADER_SIZE, hdr)
    raw = hdr.read_bytes()
    hdr.unlink()
    if raw[:4] != b"PK\x03\x04":
        raise RuntimeError(f"{info.filename}: bad local file header")
    fnlen = int.from_bytes(raw[26:28], "little")
    extralen = int.from_bytes(raw[28:30], "little")
    data_start = info.header_offset + LOCAL_HEADER_SIZE + fnlen + extralen

    _download_range(url, data_start, info.compress_size, dest)
    return dest


def _write_member(zout, name, raw_path, compress_type):
    with open(raw_path, "rb") as fin, zout.open(name, "w", force_zip64=True) as fout:
        if compress_type == 0:
            shutil.copyfileobj(fin, fout, CHUNK)
        elif compress_type == 8:
            d = zlib.decompressobj(-15)
            while chunk := fin.read(CHUNK):
                fout.write(d.decompress(chunk))
            fout.write(d.flush())
        else:
            raise RuntimeError(f"{name}: unsupported compression method {compress_type}")


def resilient_download_xml_mastr(save_path, bulk_date_string, bulk_data_list, xml_folder_path):
    """Drop-in replacement for open_mastr's download_xml_Mastr."""
    if os.path.exists(save_path):
        missing, _ = check_download_completeness(save_path, bulk_data_list)
        if not missing:
            log(f"MaStR file already present: {save_path}")
            return
        log(f"Existing {save_path} lacks {missing}, rebuilding it.")

    url = _resolve_url(bulk_date_string)
    log(f"Using {url}")

    rzf = RemoteZipFile(url)
    infos = _with_retry("Reading the zip directory", rzf.infolist)
    by_name = {i.filename: i for i in infos}
    members = _wanted_members(list(by_name), bulk_data_list)
    total = sum(by_name[m].compress_size for m in members)
    log(f"{len(members)} files to fetch ({total / 1e6:.0f} MB compressed).")

    staging_dir = STAGING_ROOT / Path(url).stem  # e.g. Gesamtdatenexport_20261201_26.2
    staging_dir.mkdir(parents=True, exist_ok=True)
    # Parts from other days are useless now.
    for old in STAGING_ROOT.iterdir():
        if old != staging_dir:
            shutil.rmtree(old, ignore_errors=True)

    started = time.time()
    for n, name in enumerate(members, 1):
        _stage_member(url, by_name[name], staging_dir)
        if n % 10 == 0 or n == len(members):
            log(f"Fetched {n}/{len(members)} files ({round(time.time() - started)}s).")

    log("All files fetched, building the local zip...")
    tmp_path = f"{save_path}.tmp"
    if os.path.exists(tmp_path):
        os.remove(tmp_path)
    with zipfile.ZipFile(tmp_path, "w", zipfile.ZIP_DEFLATED) as zout:
        for name in members:
            _write_member(zout, name, staging_dir / f"{name}.raw", by_name[name].compress_type)
    os.replace(tmp_path, save_path)
    shutil.rmtree(staging_dir, ignore_errors=True)
    log(f"MaStR export saved to {save_path} in {round(time.time() - started)}s.")


def install():
    """Make open_mastr's Mastr.download() use the resilient downloader."""
    import open_mastr.mastr

    open_mastr.mastr.download_xml_Mastr = resilient_download_xml_mastr
