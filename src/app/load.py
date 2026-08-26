"""Write the output parquet as an idempotent partition overwrite."""

import logging
from pathlib import Path

import polars as pl

log = logging.getLogger(__name__)


def partition_key(year: int, month: int) -> str:
    return f"year={year}/month={month:02d}/zone_daily.parquet"


def write_output(df: pl.DataFrame, output_dir: str, year: int, month: int) -> str:
    path = Path(output_dir) / partition_key(year, month)
    path.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(path)
    log.info("wrote %d rows to %s", df.height, path)
    return str(path)
