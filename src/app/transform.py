"""Business transformation: cleaned trips -> daily per-zone aggregates."""

import polars as pl


def build_zone_daily(trips: pl.LazyFrame, zones: pl.LazyFrame) -> pl.LazyFrame:
    """One row per pickup date x borough x zone."""
    duration_min = (
        pl.col("tpep_dropoff_datetime") - pl.col("tpep_pickup_datetime")
    ).dt.total_seconds() / 60

    return (
        trips.join(
            zones.select("LocationID", "Borough", "Zone"),
            left_on="PULocationID",
            right_on="LocationID",
            how="inner",
        )
        .with_columns(
            pickup_date=pl.col("tpep_pickup_datetime").dt.date(),
            duration_min=duration_min,
        )
        .group_by("pickup_date", "Borough", "Zone")
        .agg(
            trip_count=pl.len(),
            avg_duration_min=pl.col("duration_min").mean().round(2),
            avg_distance_mi=pl.col("trip_distance").mean().round(2),
            avg_fare=pl.col("fare_amount").mean().round(2),
            total_revenue=pl.col("total_amount").sum().round(2),
        )
        .rename({"Borough": "borough", "Zone": "zone"})
        .sort("pickup_date", "borough", "zone")
    )
