from datetime import datetime, timedelta

import polars as pl
import pytest


@pytest.fixture
def zones() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "LocationID": [1, 2, 3, 264],
            "Borough": ["Manhattan", "Manhattan", "Queens", "Unknown"],
            "Zone": ["Upper East Side", "Midtown", "JFK Airport", "NV"],
            "service_zone": ["Yellow", "Yellow", "Airports", "N/A"],
        }
    )


def make_trip(
    pickup: datetime = datetime(2025, 1, 1, 10, 0),
    duration_min: float = 10,
    zone_id: int | None = 1,
    distance: float = 2.0,
    fare: float = 10.0,
    total: float = 12.0,
) -> dict:
    return {
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": pickup + timedelta(minutes=duration_min),
        "PULocationID": zone_id,
        "trip_distance": distance,
        "fare_amount": fare,
        "total_amount": total,
    }


def trips_frame(rows: list[dict]) -> pl.LazyFrame:
    return pl.DataFrame(rows).lazy()
