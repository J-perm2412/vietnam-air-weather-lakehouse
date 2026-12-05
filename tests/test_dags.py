"""Offline AST validation tests for Airflow DAG definitions."""

from __future__ import annotations

import ast
from pathlib import Path

DAGS_DIR = Path(__file__).resolve().parents[1] / "orchestration" / "dags"

EXPECTED_BACKFILL_TASK_IDS = {
    "extract_weather",
    "extract_aqi",
    "bronze_to_silver",
    "dbt_seed",
    "dbt_run",
    "dbt_test",
}

EXPECTED_DAILY_TASK_IDS = EXPECTED_BACKFILL_TASK_IDS | {
    "extract_weather_forecast",
    "extract_aqi_forecast",
    "forecast_to_silver",
}


def _extract_dag_metadata(dag_path: Path) -> tuple[set[str], set[str]]:
    source = dag_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(dag_path))

    dag_ids: set[str] = set()
    task_ids: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            for kw in node.keywords:
                if kw.arg == "dag_id" and isinstance(kw.value, ast.Constant):
                    dag_ids.add(str(kw.value.value))
                elif kw.arg == "task_id" and isinstance(kw.value, ast.Constant):
                    task_ids.add(str(kw.value.value))
    return dag_ids, task_ids


def test_daily_dag_ast_and_tasks() -> None:
    dag_file = DAGS_DIR / "vn_air_weather_daily.py"
    assert dag_file.exists()
    dag_ids, task_ids = _extract_dag_metadata(dag_file)
    assert dag_ids == {"vn_air_weather_daily"}
    assert task_ids == EXPECTED_DAILY_TASK_IDS


def test_backfill_dag_ast_and_tasks() -> None:
    dag_file = DAGS_DIR / "vn_air_weather_backfill.py"
    assert dag_file.exists()
    dag_ids, task_ids = _extract_dag_metadata(dag_file)
    assert dag_ids == {"vn_air_weather_backfill"}
    assert task_ids == EXPECTED_BACKFILL_TASK_IDS
