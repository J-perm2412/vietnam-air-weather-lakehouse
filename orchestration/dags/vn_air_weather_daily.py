"""Daily Airflow DAG orchestrating Bronze ingestion, Silver DuckDB, and Gold dbt."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PIPELINE_PYTHON = "${PIPELINE_VENV}/bin/python"
DBT_BIN = "${PIPELINE_VENV}/bin/dbt"
DBT_PROJECT_DIR = "${PROJECT_DIR}/dbt_project"
TARGET_DATE = "{{ dag_run.conf.get('target_date', ds) }}"
ISSUE_DATE = "{{ dag_run.conf.get('issue_date', data_interval_end | ds) }}"

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=30),
}

with DAG(
    dag_id="vn_air_weather_daily",
    description="Daily Vietnam Weather & Air Quality Lakehouse pipeline (Bronze -> Silver -> Gold).",
    default_args=default_args,
    schedule="0 1 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    tags=["lakehouse", "vietnam", "daily"],
) as dag:
    extract_weather = BashOperator(
        task_id="extract_weather",
        bash_command=(
            f"{PIPELINE_PYTHON} -m ingestion.load_bronze "
            f"--start-date {TARGET_DATE} --end-date {TARGET_DATE} --source weather"
        ),
    )

    extract_aqi = BashOperator(
        task_id="extract_aqi",
        bash_command=(
            f"{PIPELINE_PYTHON} -m ingestion.load_bronze "
            f"--start-date {TARGET_DATE} --end-date {TARGET_DATE} --source air_quality"
        ),
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        pool="duckdb_write",
        bash_command=(
            f"{PIPELINE_PYTHON} -m processing.bronze_to_silver "
            f"--start-date {TARGET_DATE} --end-date {TARGET_DATE}"
        ),
    )

    extract_weather_forecast = BashOperator(
        task_id="extract_weather_forecast",
        bash_command=(
            f"{PIPELINE_PYTHON} -m ingestion.load_forecast "
            f"--issue-date {ISSUE_DATE} --source weather_forecast"
        ),
    )

    extract_aqi_forecast = BashOperator(
        task_id="extract_aqi_forecast",
        bash_command=(
            f"{PIPELINE_PYTHON} -m ingestion.load_forecast "
            f"--issue-date {ISSUE_DATE} --source aqi_forecast"
        ),
    )

    forecast_to_silver = BashOperator(
        task_id="forecast_to_silver",
        pool="duckdb_write",
        bash_command=(
            f"{PIPELINE_PYTHON} -m processing.forecast_to_silver "
            f"--issue-date {ISSUE_DATE}"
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

    [extract_weather, extract_aqi] >> bronze_to_silver >> dbt_seed
    [extract_weather_forecast, extract_aqi_forecast] >> forecast_to_silver >> dbt_seed
    dbt_seed >> dbt_run >> dbt_test
