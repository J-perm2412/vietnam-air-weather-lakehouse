"""Offline AST and configuration validation tests for v2.0 Iceberg/Spark/Trino stack."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest
import yaml

ROOT_DIR = Path(__file__).resolve().parents[1]

V2_PYTHON_FILES = [
    ROOT_DIR / "processing" / "spark_session.py",
    ROOT_DIR / "processing" / "spark_bronze_to_silver.py",
    ROOT_DIR / "processing" / "spark_forecast_to_silver.py",
    ROOT_DIR / "orchestration" / "dags" / "vn_air_weather_v2_iceberg.py",
]

EXPECTED_V2_DAG_TASK_IDS = {
    "extract_weather",
    "extract_aqi",
    "extract_weather_forecast",
    "extract_aqi_forecast",
    "dbt_seed_trino",
    "dbt_run_trino",
    "dbt_test_trino",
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


@pytest.mark.parametrize("file_path", V2_PYTHON_FILES, ids=lambda p: p.name)
def test_v2_python_files_parse_cleanly(file_path: Path) -> None:
    assert file_path.exists(), f"Missing v2.0 file: {file_path}"
    source = file_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(file_path))
    assert isinstance(tree, ast.Module)


def test_v2_iceberg_dag_ast_and_tasks() -> None:
    dag_file = ROOT_DIR / "orchestration" / "dags" / "vn_air_weather_v2_iceberg.py"
    assert dag_file.exists()
    dag_ids, task_ids = _extract_dag_metadata(dag_file)
    assert dag_ids == {"vn_air_weather_v2_iceberg"}
    assert task_ids == EXPECTED_V2_DAG_TASK_IDS


def test_trino_iceberg_catalog_properties() -> None:
    props_path = ROOT_DIR / "docker" / "trino" / "catalog" / "iceberg.properties"
    assert props_path.exists()

    props: dict[str, str] = {}
    for raw_line in props_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        key, value = line.split("=", 1)
        props[key.strip()] = value.strip()

    assert props.get("connector.name") == "iceberg"
    assert props.get("iceberg.catalog.type") == "rest"
    assert props.get("s3.path-style-access") == "true"


def test_trino_jvm_config() -> None:
    jvm_path = ROOT_DIR / "docker" / "trino" / "jvm.config"
    assert jvm_path.exists()
    options = {
        line.strip()
        for line in jvm_path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    }
    assert "-Xmx1536m" in options


def test_spark_defaults_conf() -> None:
    conf_path = ROOT_DIR / "docker" / "spark" / "spark-defaults.conf"
    assert conf_path.exists()
    content = conf_path.read_text(encoding="utf-8")
    assert re.search(r"^spark\.master(?:\s+|=)local\[2\]\s*$", content, re.MULTILINE)


def test_dbt_profiles_has_trino_target() -> None:
    profiles_path = ROOT_DIR / "dbt_project" / "profiles.yml"
    assert profiles_path.exists()
    raw_text = profiles_path.read_text(encoding="utf-8")
    # Replace unquoted Jinja expressions (e.g. port) before yaml.safe_load.
    sanitized = re.sub(
        r"^(\s*[^:\n]+:\s*)(\{\{.*?\}\})\s*$",
        r"\1'__jinja__'",
        raw_text,
        flags=re.MULTILINE,
    )
    profiles = yaml.safe_load(sanitized)
    outputs = profiles["vietnam_air_weather"]["outputs"]
    assert "trino" in outputs
    trino_cfg = outputs["trino"]
    assert trino_cfg["type"] == "trino"
    assert trino_cfg["schema"] == "gold"
