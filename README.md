# NYC Yellow Taxi ETL

Monthly [NYC TLC yellow taxi trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
→ validated → joined with the taxi zone lookup → aggregated to **daily per-zone metrics** → Parquet.

Output: one row per `pickup_date × borough × zone` with `trip_count`, `avg_duration_min`,
`avg_distance_mi`, `avg_fare`, `total_revenue` (~7,100 rows for January 2025), written to
`<output>/year=YYYY/month=MM/zone_daily.parquet`. Each run **overwrites its own partition**,
so re-runs and backfills are idempotent.

## Layout

```
src/app/            the ETL package
  cli.py            python -m app run --year 2025 --month 1
  config.py         URLs, schema contract, DQ thresholds
  extract.py        download + cache, open as Polars LazyFrames
  validate.py       data quality (see below)
  transform.py      join + aggregation (pure, easily testable)
  load.py           idempotent partition write
  pipeline.py       wires the steps together
tests/              unit tests on small in-memory frames, no network
dags/nyc_taxi_etl.py  Airflow DAG (thin wrapper around the Docker image)
notebooks/          quick look at the output parquet
Dockerfile          multi-stage build (uv builder -> slim runtime)
.github/workflows/  CI: ruff + pytest on every push/PR
```

## Run locally

Requires [uv](https://docs.astral.sh/uv/).

```sh
uv sync
uv run python -m app run --year 2025 --month 1
# output: data/output/year=2025/month=01/zone_daily.parquet
```

Source files are cached in `data/raw/` (`--force` re-downloads).

## Tests & lint

```sh
uv run pytest
uv run ruff check .
```

The same checks run in GitHub Actions ([ci.yml](.github/workflows/ci.yml)) on every push.

## Docker

```sh
docker build -t nyc-taxi-etl .
docker run --rm -v "$PWD/data:/home/etl/data" nyc-taxi-etl run --year 2025 --month 1
```

## Data quality

Two tiers, implemented in Polars in [validate.py](src/app/validate.py):

- **Hard failures** abort the run: missing/wrong-dtype required columns, broken or empty
  zone lookup, empty input, or **> 20 % of rows failing row checks** (a spike that big
  means a broken source file — better no data than wrong data).
- **Row-level rules** drop individual bad rows, counted per rule and logged: pickup outside
  the target month (the files really contain stray 2001/2098 dates), non-positive or > 24 h
  duration, non-positive fare, distance outside the plausibility bounds in `config.py`,
  missing values, pickup zone unknown or mapped to the "Unknown"/"N/A" borough.

For January 2025 this drops ~6.6 % of 3.47 M rows; the per-rule counters in the log are the
first thing to check when a run behaves oddly.

## Airflow

[dags/nyc_taxi_etl.py](dags/nyc_taxi_etl.py) runs daily and contains **no business logic** —
it resolves the target month, checks the source exists, and launches the Docker image.
The TLC publishes monthly with a ~2-month lag, so most daily runs either re-refresh the
newest month (harmless, idempotent) or **skip** cleanly when nothing is published — a skip
is normal, a failure means a human should look. Retries with backoff handle transient
network errors; `max_active_runs=1` prevents concurrent writes to one partition; manual
runs/backfills pin a month via run config `{"year": 2024, "month": 11}`; `doc_md` carries
a runbook for on-call. Locally it uses `DockerOperator`; in AWS the same task would be
`LambdaInvokeFunctionOperator`/`EcsRunTaskOperator` against the same image.

## Deployment (design only — not implemented)

I used the time budget on the ETL, tests and DAG; the cloud deployment is designed but
not provisioned. The plan, had I continued:

```
GitHub Actions ──push image──▶ ECR ──▶ Lambda (container) ──writes──▶ S3
        (OIDC, no stored keys)              ▲      │
                                 EventBridge daily │ logs ▶ CloudWatch
```

- **Why Lambda**: one short run per day over ~50 MB fits the free tier comfortably
  (well under the 15 min / 10 GB limits), with no idle servers to pay for.
- **What it would take**: a second Dockerfile target on the AWS Lambda base image with a
  thin `lambda_handler.py` calling the same `run_pipeline()` as the CLI; an `s3://`
  branch in `load.py` (boto3 upload); CI extended to push the image to ECR via a GitHub
  OIDC role and repoint the function. EventBridge Scheduler triggers it daily; the
  handler resolves the newest published month itself (probe with HTTP HEAD, skip when
  nothing new is online); manual/backfill runs pass `{"year": 2025, "month": 1}` in the
  invoke payload. Logs and an alarm on the `Errors` metric live in CloudWatch.
- **Why this was the part to cut**: the assignment marks deployment optional, and
  everything reviewable without an AWS account — code, tests, Docker image, DAG — works
  locally as documented above.

## Scaling: what changes with much more data

In order, climbing only as far as needed:

1. **Nothing yet** — the pipeline is lazy Polars end to end; with predicate/projection
   pushdown and streaming it handles bigger-than-RAM months on one machine. First knobs
   are pure config: a bigger machine or container (in the deployment design above: more
   Lambda memory, then the same image on ECS Fargate when the 15-min limit binds).
2. **Partition and fan out** — the unit of work is already parameterized (year/month);
   split by day and run slices in parallel (Airflow dynamic task mapping), each writing
   its own partition.
3. **Distributed / SQL over the lake** — only at TB scale: Athena over the (already
   Hive-partitioned) S3 parquet is the cheapest step up; Spark/EMR or a warehouse when
   transformations outgrow single-node semantics.

## Known gaps

- No cloud deployment — see the design section above for what's missing, how I would
  build it, and why I prioritized the ETL, tests and DAG instead.
- DQ thresholds are constants, not config — good enough for one dataset, would move to
  per-dataset config with more pipelines.
- No integration test hitting the real URL (kept tests offline and deterministic); the
  end-to-end path is covered by running the CLI/container against January 2025.
