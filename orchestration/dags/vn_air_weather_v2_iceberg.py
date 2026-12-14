"""On-demand v2.0 Airflow DAG for Bronze ingestion and Gold dbt-trino execution."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PIPELINE_PYTHON = "${PIPELINE_VENV}/bin/python"
DBT_BIN = "${PIPELINE_VENV}/bin/dbt"
DBT_PROJECT_DIR = "${PROJECT_DIR}/dbt_project"
TARGET_DATE = "{{ dag_run.conf.get('target_date', ds) }}"
ISSUE_DATE = "{{ dag_run.conf.get('issue_date', data_interval_end | ds) }}"

DAG_DOC_MD = """
### Vietnam Air & Weather Lakehouse — v2.0 Iceberg & Trino (Right-Sized Option B)

This DAG runs on demand (`schedule=None`) when the Docker Compose `v2` profile is active
(`docker compose --profile v2 up -d --build`). To keep the Airflow container lightweight without
embedding Java or PySpark, Silver Iceberg compaction runs in the dedicated `lakehouse-spark`
container, creating a clean 2-step workflow:

1. **Silver Iceberg ETL (`lakehouse-spark`)**:
   - Run `make spark-silver` (executes `processing.spark_bronze_to_silver` in `lakehouse-spark`)
     and `make spark-forecast` (executes `processing.spark_forecast_to_silver`) using Spark
     `local[2]` + Iceberg REST catalog (`http://iceberg-rest:8181`).
2. **Gold Data Modeling (`dbt-trino`)**:
   - Run `make dbt-build-trino` or trigger this DAG to execute `dbt_seed_trino`,
     `dbt_run_trino`, and `dbt_test_trino` against `iceberg.gold` via Trino (`pool="duckdb_write"`
     serializes Gold writes on 16 GB RAM hosts).
"""

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=30),
}

with DAG(
    dag_id="vn_air_weather_v2_iceberg",
    description="On-demand v2.0 Iceberg/Trino Lakehouse DAG (Bronze -> dbt-trino Gold).",
    doc_md=DAG_DOC_MD,
    default_args=default_args,
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    tags=["lakehouse", "vietnam", "v2", "iceberg", "trino"],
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

    dbt_seed_trino = BashOperator(
        task_id="dbt_seed_trino",
        pool="duckdb_write",
        bash_command=(
            f"{DBT_BIN} seed --target trino "
            f"--project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        ),
    )

    dbt_run_trino = BashOperator(
        task_id="dbt_run_trino",
        pool="duckdb_write",
        bash_command=(
            f"{DBT_BIN} run --target trino "
            f"--project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        ),
    )

    dbt_test_trino = BashOperator(
        task_id="dbt_test_trino",
        pool="duckdb_write",
        bash_command=(
            f"{DBT_BIN} test --target trino "
            f"--project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        ),
    )

    [
        extract_weather,
        extract_aqi,
        extract_weather_forecast,
        extract_aqi_forecast,
    ] >> dbt_seed_trino
    dbt_seed_trino >> dbt_run_trino >> dbt_test_trino
