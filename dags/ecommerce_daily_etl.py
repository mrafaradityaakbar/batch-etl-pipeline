"""Daily batch ETL: simulated e-commerce source -> PostgreSQL warehouse.

extract -> load_raw -> transform -> quality_check -> record_run

* Idempotent: every step works on one batch_date partition and can be re-run.
* Retries: 3 attempts with exponential backoff.
* Failures: every failed attempt is written to audit.task_failures.
"""

from __future__ import annotations

import os
from datetime import date, datetime, timedelta

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

from etl import pipeline

CONN_ID = "warehouse"
LANDING_DIR = os.environ.get("ETL_LANDING_DIR", "/opt/airflow/data/landing")
FLAKY_RATE = float(os.environ.get("ETL_SIMULATE_FLAKY_SOURCE", "0"))
MAX_REJECT_RATIO = float(os.environ.get("ETL_MAX_REJECT_RATIO", "0.10"))


def _conn():
    return PostgresHook(postgres_conn_id=CONN_ID).get_conn()


def _log_failure(context, will_retry: bool) -> None:
    ti = context["ti"]
    ds = context.get("ds")
    conn = _conn()
    try:
        pipeline.record_failure(
            conn,
            dag_id=ti.dag_id,
            task_id=ti.task_id,
            run_id=ti.run_id,
            batch_date=date.fromisoformat(ds) if ds else None,
            try_number=ti.try_number,
            will_retry=will_retry,
            error=repr(context.get("exception")),
        )
    finally:
        conn.close()


def on_retry(context):
    _log_failure(context, will_retry=True)


def on_failure(context):
    _log_failure(context, will_retry=False)


default_args = {
    "owner": "budy",
    "retries": 3,
    "retry_delay": timedelta(seconds=20),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=5),
    "on_retry_callback": on_retry,
    "on_failure_callback": on_failure,
}


@dag(
    dag_id="ecommerce_daily_etl",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=True,          # backfill every day since start_date on first boot
    max_active_runs=1,     # process days in order
    default_args=default_args,
    tags=["etl", "postgres", "portfolio"],
    doc_md=__doc__,
)
def ecommerce_daily_etl():

    @task
    def extract(ds=None, ti=None) -> dict:
        return pipeline.extract(date.fromisoformat(ds), LANDING_DIR,
                                flaky_rate=FLAKY_RATE, try_number=ti.try_number)

    @task
    def load_raw(extracted: dict, ds=None) -> dict:
        conn = _conn()
        try:
            loaded = pipeline.load_raw(conn, date.fromisoformat(ds), LANDING_DIR)
        finally:
            conn.close()
        if loaded != extracted:
            raise pipeline.DataQualityError(f"row count drift: extracted {extracted}, loaded {loaded}")
        return loaded

    @task
    def transform(raw_counts: dict, ds=None) -> dict:
        conn = _conn()
        try:
            return pipeline.transform(conn, date.fromisoformat(ds))
        finally:
            conn.close()

    @task(retries=0)  # bad data will not fix itself by retrying
    def quality_check(stats: dict, raw_counts: dict) -> None:
        pipeline.quality_check(stats, raw_counts, MAX_REJECT_RATIO)

    @task
    def record_run(stats: dict, raw_counts: dict, ds=None, run_id=None) -> None:
        conn = _conn()
        try:
            pipeline.record_run(conn, date.fromisoformat(ds), run_id, raw_counts, stats)
        finally:
            conn.close()

    raw = load_raw(extract())
    stats = transform(raw)
    quality_check(stats, raw) >> record_run(stats, raw)


ecommerce_daily_etl()
