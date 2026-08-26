from datetime import datetime

import polars as pl
import pytest

from app.validate import (
    DataQualityError,
    check_dropped_ratio,
    check_trips_schema,
    check_zones,
    clean_trips,
)
from conftest import make_trip, trips_frame

VALID_ZONE_IDS = [1, 2, 3]


def test_schema_accepts_valid_frame():
    check_trips_schema(trips_frame([make_trip()]).collect_schema())


def test_schema_rejects_missing_column():
    frame = trips_frame([make_trip()]).drop("fare_amount")
    with pytest.raises(DataQualityError, match="fare_amount"):
        check_trips_schema(frame.collect_schema())


def test_schema_rejects_wrong_dtype():
    frame = trips_frame([make_trip()]).with_columns(pl.col("trip_distance").cast(pl.String))
    with pytest.raises(DataQualityError, match="trip_distance"):
        check_trips_schema(frame.collect_schema())


@pytest.mark.parametrize(
    ("rule", "bad_trip"),
    [
        ("missing_required_value", make_trip(zone_id=None)),
        ("pickup_outside_target_month", make_trip(pickup=datetime(2001, 1, 5))),
        ("non_positive_duration", make_trip(duration_min=0)),
        ("duration_over_max", make_trip(duration_min=25 * 60)),
        ("non_positive_fare", make_trip(fare=-5.0)),
        ("distance_out_of_range", make_trip(distance=0.0)),
        ("unknown_pickup_zone", make_trip(zone_id=264)),
    ],
)
def test_each_rule_drops_its_bad_row(rule, bad_trip):
    trips = trips_frame([make_trip(), bad_trip])

    cleaned, counts = clean_trips(trips, 2025, 1, VALID_ZONE_IDS)

    assert counts[rule] == 1, counts
    assert counts["rows_in"] == 2
    assert counts["rows_dropped"] == 1
    assert cleaned.collect().height == 1


def test_clean_keeps_good_rows_untouched():
    trips = trips_frame([make_trip(), make_trip(zone_id=2)])
    cleaned, counts = clean_trips(trips, 2025, 1, VALID_ZONE_IDS)
    assert counts["rows_dropped"] == 0
    assert cleaned.collect().height == 2


def test_dropped_ratio_over_limit_fails():
    with pytest.raises(DataQualityError, match="refusing to publish"):
        check_dropped_ratio({"rows_in": 100, "rows_dropped": 30})


def test_dropped_ratio_within_limit_passes():
    check_dropped_ratio({"rows_in": 100, "rows_dropped": 10})


def test_empty_input_fails():
    with pytest.raises(DataQualityError, match="no rows"):
        check_dropped_ratio({"rows_in": 0, "rows_dropped": 0})


def test_zones_with_duplicate_ids_fail(zones):
    duplicated = pl.concat([zones, zones.head(1)])
    with pytest.raises(DataQualityError, match="duplicate"):
        check_zones(duplicated)
