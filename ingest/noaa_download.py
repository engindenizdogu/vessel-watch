"""Download NOAA MarineCadastre daily AIS CSVs into data/raw (about 360 MB zipped, 1 GB unzipped per day).

Days already in data/raw are skipped. Each zip is written to a temporary file, its CSV is unpacked
to AIS_YYYY_MM_DD.csv, and the zip is deleted.
"""

import argparse
import shutil
import time
import zipfile
import zlib
from datetime import date, timedelta
from pathlib import Path

import requests

from pipeline.config import load_config


def file_url(pattern: str, day: date) -> str:
    """Fill the configured URL pattern for one day."""
    return pattern.format(year=day.year, month=day.month, day=day.day)


class SlowDownload(Exception):
    """The connection fell below the configured speed floor."""


class CorruptArchive(Exception):
    """The downloaded zip is complete but does not unpack (some NOAA files are damaged at the source)."""


def _fetch(url: str, path: Path, offset: int, min_bytes_per_s: float, window_s: float) -> int:
    """Write `url` to `path` from byte `offset` on; return the file's total size in bytes.

    Raises SlowDownload when fewer than `min_bytes_per_s` arrive on average over `window_s` seconds.
    """
    headers = {"Range": f"bytes={offset}-"} if offset else {}
    with requests.get(url, headers=headers, stream=True, timeout=60) as resp:
        resp.raise_for_status()
        resumed = resp.status_code == 206  # a plain 200 means the server sent the whole file again
        total = int(resp.headers["Content-Range"].split("/")[-1] if resumed else resp.headers["Content-Length"])
        with open(path, "ab" if resumed else "wb") as f:
            window_start, window_bytes = time.monotonic(), 0
            for chunk in resp.iter_content(chunk_size=1 << 18):
                f.write(chunk)
                window_bytes += len(chunk)
                elapsed = time.monotonic() - window_start
                if elapsed >= window_s:
                    if window_bytes / elapsed < min_bytes_per_s:
                        raise SlowDownload(f"slow connection ({window_bytes / elapsed / 1e6:.2f} MB/s)")
                    window_start, window_bytes = time.monotonic(), 0
    return total


def download_day(url: str, csv_path: Path, noaa: dict) -> None:
    """Download one daily zip and unpack its single CSV to `csv_path`.

    A connection slower than `noaa.min_mb_per_s` (or one that drops) is closed and the download resumes from
    the last byte written, up to `noaa.max_reconnects` times.
    """
    zip_path = csv_path.with_suffix(".zip.part")
    zip_path.unlink(missing_ok=True)
    total = None
    for _ in range(noaa["max_reconnects"] + 1):
        have = zip_path.stat().st_size if zip_path.exists() else 0
        if total is not None and have == total:
            break
        try:
            total = _fetch(url, zip_path, have, noaa["min_mb_per_s"] * 1e6, noaa["speed_window_s"])
        except (SlowDownload, requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError) as e:
            have = zip_path.stat().st_size if zip_path.exists() else 0
            print(f"  {e}; reconnecting at {have / 1e6:,.0f} MB" + (f" of {total / 1e6:,.0f}" if total else ""))
            continue
        if zip_path.stat().st_size == total:
            break
    else:
        raise RuntimeError(f"{url}: incomplete after {noaa['max_reconnects']} reconnects")

    tmp_csv = csv_path.with_suffix(".csv.part")
    try:
        with zipfile.ZipFile(zip_path) as zf:
            members = [m for m in zf.namelist() if m.endswith(".csv")]
            if len(members) != 1:
                raise RuntimeError(f"expected one CSV in {url}, found {members}")
            # Copy the member to our own file name instead of extracting, so archive paths are never trusted.
            with zf.open(members[0]) as src, open(tmp_csv, "wb") as dst:
                shutil.copyfileobj(src, dst)
    except (zipfile.BadZipFile, zlib.error, EOFError) as e:
        tmp_csv.unlink(missing_ok=True)
        zip_path.unlink()
        raise CorruptArchive(f"{url}: {e}") from e
    tmp_csv.rename(csv_path)
    zip_path.unlink()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, required=True, help="first day, YYYY-MM-DD")
    parser.add_argument("--end", type=date.fromisoformat, required=True, help="last day (inclusive), YYYY-MM-DD")
    args = parser.parse_args()

    cfg = load_config()
    raw_dir = cfg["paths"]["raw"]
    raw_dir.mkdir(parents=True, exist_ok=True)

    day = args.start
    while day <= args.end:
        csv_path = raw_dir / f"AIS_{day:%Y_%m_%d}.csv"
        if csv_path.exists():
            print(f"{day}: already downloaded")
        else:
            url = file_url(cfg["noaa"]["file_url"], day)
            start = time.monotonic()
            download_day(url, csv_path, cfg["noaa"])
            size_mb = csv_path.stat().st_size / 1e6
            print(f"{day}: {size_mb:,.0f} MB in {time.monotonic() - start:.0f} s")
        day += timedelta(days=1)


if __name__ == "__main__":
    main()
