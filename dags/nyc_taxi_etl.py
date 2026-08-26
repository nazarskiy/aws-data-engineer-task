"""Daily NYC yellow taxi ETL.

The DAG invokes with --year/--month. The source is
published monthly with a ~2 month lag, so the daily run resolves the newest
month that should exist, skips cleanly when it is not published yet, and
otherwise (re)processes it.

Manual runs / backfills: trigger with config {"year": 2024, "month": 11} to
pin a specific month.
"""

import logging
import urllib.error
import urllib.request

import pendulum
from airflow.decorators import dag, task
from airflow.providers.docker.operators.docker import DockerOperator

log = logging.getLogger(__name__)

IMAGE = "nyc-taxi-etl:latest"  # in AWS: <account>.dkr.ecr.<region>.amazonaws.com/nyc-taxi-etl
TRIPS_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{year}-{month:02d}.parquet"
SOURCE_LAG_MONTHS = 2

DOC = """

* **What it does**: downloads one month of yellow taxi trips, validates it,
  aggregates to daily per-zone metrics, writes one parquet partition.
* **Skipped (pink) runs are normal**: the TLC publishes monthly with ~2 month
  lag; `check_source_available` skips the day when the target month is not
  online yet. No action needed.
* **Failure after retries**: open the `run_etl` log. A `DataQualityError`
  means the source file is broken or dirtier than our threshold — check the
  DQ counters in the log before blaming the pipeline. Network errors heal on
  retry; if CloudFront is down, just wait and clear the task.
* **Re-run / backfill a month**: trigger the DAG with config
  `{"year": YYYY, "month": M}`. Re-running is always safe — the run
  overwrites its own `year=/month=` partition.
"""


def alert_on_failure(context) -> None:
    log.error("DAG %s failed for run %s", context["dag"].dag_id, context["run_id"])


@dag(
    dag_id="nyc_taxi_etl",
    description="Daily refresh of NYC yellow taxi zone aggregates",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,  # never run the same partition
    default_args={
        "owner": "data-engineering",
        "retries": 3,
        "retry_delay": pendulum.duration(minutes=5),
        "retry_exponential_backoff": True,
        "execution_timeout": pendulum.duration(minutes=30),
        "on_failure_callback": alert_on_failure,
    },
    doc_md=DOC,
    tags=["nyc-taxi", "etl"],
)
def nyc_taxi_etl():
    @task
    def resolve_target_month(**context) -> dict:
        """Month pinned in the run config, else newest month that should be published."""
        conf = (context["dag_run"].conf or {}) if context.get("dag_run") else {}
        if conf.get("year") and conf.get("month"):
            return {"year": int(conf["year"]), "month": int(conf["month"])}
        target = context["logical_date"].subtract(months=SOURCE_LAG_MONTHS)
        return {"year": target.year, "month": target.month}

    @task.short_circuit
    def check_source_available(target: dict) -> bool:
        """Skip (not fail) the run while the month is not published yet."""
        url = TRIPS_URL.format(**target)
        request = urllib.request.Request(url, method="HEAD")
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return response.status == 200
        except (urllib.error.HTTPError, urllib.error.URLError) as exc:
            log.info("source not available (%s): %s", exc, url)
            return False

    target = resolve_target_month()

    run_etl = DockerOperator(
        task_id="run_etl",
        image=IMAGE,
        command=[
            "run",
            "--year",
            "{{ ti.xcom_pull(task_ids='resolve_target_month')['year'] }}",
            "--month",
            "{{ ti.xcom_pull(task_ids='resolve_target_month')['month'] }}",
            "--output",
            "{{ var.value.get('nyc_taxi_output_uri', 'data/output') }}",
        ],
        auto_remove="success",
        mount_tmp_dir=False,
    )

    check_source_available(target) >> run_etl


nyc_taxi_etl()
