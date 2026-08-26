from datetime import date, datetime

from app.transform import build_zone_daily
from conftest import make_trip, trips_frame


def test_aggregates_per_date_and_zone(zones):
    trips = trips_frame(
        [
            # two trips, zone 1, Jan 1
            make_trip(datetime(2025, 1, 1, 8, 0), duration_min=10, distance=1.0, fare=10, total=12),
            make_trip(datetime(2025, 1, 1, 9, 0), duration_min=20, distance=3.0, fare=20, total=24),
            # one trip, zone 3, Jan 1
            make_trip(datetime(2025, 1, 1, 12, 0), zone_id=3, distance=15.0, fare=60, total=70),
            # one trip, zone 1, Jan 2
            make_trip(datetime(2025, 1, 2, 8, 0), duration_min=30, distance=5.0, fare=25, total=30),
        ]
    )

    result = build_zone_daily(trips, zones.lazy()).collect()

    assert result.columns == [
        "pickup_date",
        "borough",
        "zone",
        "trip_count",
        "avg_duration_min",
        "avg_distance_mi",
        "avg_fare",
        "total_revenue",
    ]
    assert result.height == 3

    zone1_jan1 = result.row(0, named=True)
    assert zone1_jan1["pickup_date"] == date(2025, 1, 1)
    assert zone1_jan1["borough"] == "Manhattan"
    assert zone1_jan1["zone"] == "Upper East Side"
    assert zone1_jan1["trip_count"] == 2
    assert zone1_jan1["avg_duration_min"] == 15.0
    assert zone1_jan1["avg_distance_mi"] == 2.0
    assert zone1_jan1["avg_fare"] == 15.0
    assert zone1_jan1["total_revenue"] == 36.0

    jfk = result.row(1, named=True)
    assert (jfk["borough"], jfk["zone"], jfk["trip_count"]) == ("Queens", "JFK Airport", 1)

    zone1_jan2 = result.row(2, named=True)
    assert zone1_jan2["pickup_date"] == date(2025, 1, 2)
    assert zone1_jan2["total_revenue"] == 30.0


def test_trips_without_zone_match_are_excluded(zones):
    trips = trips_frame([make_trip(zone_id=999)])
    assert build_zone_daily(trips, zones.lazy()).collect().height == 0
