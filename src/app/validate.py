"""Data quality checks.

Two tiers:
- hard failures raise DataQualityError and abort the run (schema breakage,
  broken zone lookup, too many bad rows);
- row-level rules drop individual bad rows, each drop counted per rule.
"""

import logging
from datetime import datetime, timedelta

import polars as pl

from app import config
from app.extract import month_shift

log = logging.getLogger(__name__)


class DataQualityError(Exception):
    pass


def check_trips_schema(schema: pl.Schema) -> None:
    """Hard fail when a required column is missing or has an unusable dtype."""
    checks = {
        "temporal": lambda dt: dt.is_temporal(),
        "integer": lambda dt: dt.is_integer(),
        "numeric": lambda dt: dt.is_numeric(),
    }
    problems = []
    for column, kind in config.REQUIRED_TRIP_COLUMNS.items():
        if column not in schema:
            problems.append(f"missing column {column!r}")
        elif not checks[kind](schema[column]):
            problems.append(f"column {column!r} has dtype {schema[column]}, expected {kind}")
    if problems:
        raise DataQualityError("trips schema check failed: " + "; ".join(problems))


def check_zones(zones: pl.DataFrame) -> None:
    missing = [c for c in config.REQUIRED_ZONE_COLUMNS if c not in zones.columns]
    if missing:
        raise DataQualityError(f"zone lookup is missing columns: {missing}")
    if zones.height == 0:
        raise DataQualityError("zone lookup is empty")
    if zones["LocationID"].n_unique() != zones.height:
        raise DataQualityError("zone lookup contains duplicate LocationIDs")


def clean_trips(
    trips: pl.LazyFrame, year: int, month: int, valid_zone_ids: list[int]
) -> tuple[pl.LazyFrame, dict[str, int]]:
    """Drop rows that fail row-level rules; return cleaned frame + drop counts.

    A row can violate several rules at once, so per-rule counts may sum to more
    than rows_dropped.
    """
    start = datetime(year, month, 1)
    end = datetime(*month_shift(year, month, 1), 1)
    pickup = pl.col("tpep_pickup_datetime")
    dropoff = pl.col("tpep_dropoff_datetime")

    rules = {
        "missing_required_value": pl.any_horizontal(
            pl.col(c).is_null() for c in config.REQUIRED_TRIP_COLUMNS
        ),
        "pickup_outside_target_month": ((pickup < start) | (pickup >= end)).fill_null(False),
        "non_positive_duration": (dropoff <= pickup).fill_null(False),
        "duration_over_max": (
            (dropoff - pickup) > timedelta(hours=config.MAX_TRIP_HOURS)
        ).fill_null(False),
        "non_positive_fare": (
            (pl.col("fare_amount") <= 0) | (pl.col("total_amount") <= 0)
        ).fill_null(False),
        "distance_out_of_range": (
            (pl.col("trip_distance") <= 0)
            | (pl.col("trip_distance") > config.MAX_TRIP_DISTANCE_MILES)
        ).fill_null(False),
        "unknown_pickup_zone": (~pl.col("PULocationID").is_in(valid_zone_ids)).fill_null(False),
    }
    any_bad = pl.any_horizontal(rules.values())

    counts = (
        trips.select(
            *(expr.sum().alias(name) for name, expr in rules.items()),
            pl.len().alias("rows_in"),
            any_bad.sum().alias("rows_dropped"),
        )
        .collect()
        .to_dicts()[0]
    )
    return trips.filter(~any_bad), counts


def check_dropped_ratio(counts: dict[str, int]) -> None:
    """Hard fail when the drop rate points at a broken source file."""
    if counts["rows_in"] == 0:
        raise DataQualityError("input file contains no rows")
    ratio = counts["rows_dropped"] / counts["rows_in"]
    if ratio > config.MAX_DROPPED_ROW_RATIO:
        raise DataQualityError(
            f"{ratio:.1%} of rows failed validation "
            f"(limit {config.MAX_DROPPED_ROW_RATIO:.0%}); refusing to publish"
        )
