"""Monthly batch pipeline: station snapshot -> trip load -> dbt build.

Each run loads the month in its data interval, so `airflow dags backfill`
can rebuild any range of history. Because loads are idempotent, re-running
a month is always safe.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

DBT = (
    "/opt/dbt-venv/bin/dbt {cmd} "
    "--project-dir /opt/airflow/dbt/bikeshare "
    "--profiles-dir /opt/airflow/dbt/bikeshare "
    "--target docker"
)


def _snapshot_stations(**_):
    from ingestion.station_info import snapshot_station_information

    snapshot_station_information()


def _load_trips(data_interval_start, **_):
    from ingestion.trips_batch import run_month

    month = data_interval_start.date().replace(day=1)
    rows = run_month(month)
    if rows == 0:
        raise ValueError(f"No rows loaded for {month:%Y-%m}")


with DAG(
    dag_id="bikeshare_batch",
    description="Load Citi Bike trips for a month and rebuild dbt models",
    start_date=datetime(2024, 1, 1),
    # Run on the 10th: Citi Bike publishes the previous month's file a few days
    # into the new month. The run covering Jan 10 - Feb 10 loads January.
    schedule="0 6 10 * *",
    catchup=False,  # use `airflow dags backfill` for history instead
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["batch", "citibike"],
) as dag:
    snapshot_stations = PythonOperator(
        task_id="snapshot_station_information",
        python_callable=_snapshot_stations,
    )

    load_trips = PythonOperator(
        task_id="load_trips",
        python_callable=_load_trips,
        execution_timeout=timedelta(hours=1),
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=DBT.format(cmd="build"),
    )

    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=DBT.format(cmd="source freshness") + " || true",  # warn only
    )

    [snapshot_stations, load_trips] >> dbt_build >> dbt_source_freshness
