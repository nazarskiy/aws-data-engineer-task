"""Wires the pipeline together: extract -> validate -> transform -> load."""

import logging
from pathlib import Path

import polars as pl

from app import config, extract, load, transform, validate

log = logging.getLogger(__name__)


def run_pipeline(
    year: int,
    month: int,
    output: str = "data/output",
    cache_dir: Path = Path("data/raw"),
    force: bool = False,
) -> dict:
    log.info("processing yellow taxi trips for %d-%02d", year, month)

    zones = extract.load_zones(cache_dir, force).collect()
    validate.check_zones(zones)
    valid_zone_ids = (
        zones.filter(~pl.col("Borough").is_in(config.INVALID_BOROUGHS))["LocationID"].to_list()
    )

    trips = extract.load_trips(year, month, cache_dir, force)
    validate.check_trips_schema(trips.collect_schema())
    trips = trips.select(*config.REQUIRED_TRIP_COLUMNS).with_columns(
        pl.col("PULocationID").cast(pl.Int64)
    )

    cleaned, counts = validate.clean_trips(trips, year, month, valid_zone_ids)
    for rule, count in counts.items():
        log.info("dq: %s = %d", rule, count)
    validate.check_dropped_ratio(counts)

    result = transform.build_zone_daily(cleaned, zones.lazy()).collect()
    if result.height == 0:
        raise validate.DataQualityError("no rows left after cleaning; refusing to publish")

    output_path = load.write_output(result, output, year, month)
    return {
        "year": year,
        "month": month,
        "rows_in": counts["rows_in"],
        "rows_dropped": counts["rows_dropped"],
        "rows_out": result.height,
        "output": output_path,
    }
