"""Manual Airflow DAG for historical backfill across a configurable date range."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

PIPELINE_PYTHON = "${PIPELINE_VENV}/bin/python"
DBT_BIN = "${PIPELINE_VENV}/bin/dbt"
DBT_PROJECT_DIR = "${PROJECT_DIR}/dbt_project"
PROVINCE_FLAG = "{% if params.provinces %} --provinces {{ params.provinces }}{% endif %}"

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=45),
}

with DAG(
    dag_id="vn_air_weather_backfill",
    description="Manual backfill DAG for Vietnam Weather & Air Quality Lakehouse.",
    default_args=default_args,
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    params={
        "start_date": Param(
            default="2026-11-27",
            type="string",
            pattern=r"^\d{4}-\d{2}-\d{2}$",
            description="Backfill start date (YYYY-MM-DD)",
        ),
        "end_date": Param(
            default="2026-12-03",
            type="string",
            pattern=r"^\d{4}-\d{2}-\d{2}$",
            description="Backfill end date (YYYY-MM-DD)",
        ),
        "provinces": Param(
            default="",
            type="string",
            pattern=r"^$|^[A-Za-z0-9_, ]+$",
            description="Optional comma-separated province IDs (empty = all 34)",
        ),
    },
    tags=["lakehouse", "vietnam", "backfill"],
) as dag:
    extract_weather = BashOperator(
        task_id="extract_weather",
        bash_command=(
            f"{PIPELINE_PYTHON} -m ingestion.load_bronze "
            "--start-date {{ params.start_date }} --end-date {{ params.end_date }} "
            f"--source weather{PROVINCE_FLAG}"
        ),
    )

    extract_aqi = BashOperator(
        task_id="extract_aqi",
        bash_command=(
            f"{PIPELINE_PYTHON} -m ingestion.load_bronze "
            "--start-date {{ params.start_date }} --end-date {{ params.end_date }} "
            f"--source air_quality{PROVINCE_FLAG}"
        ),
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        pool="duckdb_write",
        bash_command=(
            f"{PIPELINE_PYTHON} -m processing.bronze_to_silver "
            "--start-date {{ params.start_date }} --end-date {{ params.end_date }}"
        ),
    )

    dbt_seed = BashOperator(
        task_id="dbt_seed",
        pool="duckdb_write",
        bash_command=(
            f"{DBT_BIN} seed --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        ),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        pool="duckdb_write",
        bash_command=(
            f"{DBT_BIN} run --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        pool="duckdb_write",
        bash_command=(
            f"{DBT_BIN} test --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        ),
    )

    [extract_weather, extract_aqi] >> bronze_to_silver >> dbt_seed >> dbt_run >> dbt_test
