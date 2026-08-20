"""Download source files (with a local cache) and open them as Polars LazyFrames."""

import logging
import urllib.error
import urllib.request
from datetime import date
from pathlib import Path

import polars as pl

from app import config

log = logging.getLogger(__name__)


def month_shift(year: int, month: int, months: int) -> tuple[int, int]:
    idx = year * 12 + (month - 1) + months
    return idx // 12, idx % 12 + 1


def candidate_months(today: date) -> list[tuple[int, int]]:
    """Months worth trying when none is given, newest first."""
    lags = range(config.SOURCE_LAG_MONTHS, config.SOURCE_LAG_MONTHS + 3)
    return [month_shift(today.year, today.month, -lag) for lag in lags]


def trips_url(year: int, month: int) -> str:
    return config.TRIPS_URL_TEMPLATE.format(year=year, month=month)


def source_available(year: int, month: int) -> bool:
    """HEAD request; CloudFront answers 403 for months not published yet."""
    request = urllib.request.Request(trips_url(year, month), method="HEAD")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status == 200
    except (urllib.error.HTTPError, urllib.error.URLError):
        return False


def download(url: str, dest: Path, force: bool = False) -> Path:
    if dest.exists() and not force:
        log.info("using cached file %s", dest)
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    log.info("downloading %s", url)
    tmp = dest.with_suffix(dest.suffix + ".part")
    urllib.request.urlretrieve(url, tmp)
    tmp.rename(dest)
    log.info("saved %s (%.1f MB)", dest, dest.stat().st_size / 1e6)
    return dest


def load_trips(year: int, month: int, cache_dir: Path, force: bool = False) -> pl.LazyFrame:
    dest = cache_dir / f"yellow_tripdata_{year}-{month:02d}.parquet"
    return pl.scan_parquet(download(trips_url(year, month), dest, force))


def load_zones(cache_dir: Path, force: bool = False) -> pl.LazyFrame:
    dest = cache_dir / "taxi_zone_lookup.csv"
    return pl.scan_csv(download(config.ZONES_URL, dest, force))
