"""Central place for URLs, schema contracts and DQ thresholds."""

TRIPS_URL_TEMPLATE = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{year}-{month:02d}.parquet"
)
ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

# Not every column from 19 are needed
REQUIRED_TRIP_COLUMNS = {
    "tpep_pickup_datetime": "temporal",
    "tpep_dropoff_datetime": "temporal",
    "PULocationID": "integer",
    "trip_distance": "numeric",
    "fare_amount": "numeric",
    "total_amount": "numeric",
}

REQUIRED_ZONE_COLUMNS = ["LocationID", "Borough", "Zone"]

# Boroughs in the zone lookup that do not identify a real pickup location.
INVALID_BOROUGHS = ["Unknown", "N/A"]

# Thresholds of broken rows
MAX_DROPPED_ROW_RATIO = 0.20

# Tresholds
MAX_TRIP_HOURS = 24
MAX_TRIP_DISTANCE_MILES = 300

# TLC publishes a month roughly two months after it ends. When no month is
# given explicitly, we look this far back (and a bit further, see extract).
SOURCE_LAG_MONTHS = 2
