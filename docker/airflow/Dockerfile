FROM apache/airflow:2.10.5-python3.12

ENV PIPELINE_VENV=/home/airflow/pipeline-venv
ENV PROJECT_DIR=/opt/project

RUN python -m venv "${PIPELINE_VENV}" \
    && "${PIPELINE_VENV}/bin/pip" install --no-cache-dir --upgrade pip \
    && "${PIPELINE_VENV}/bin/pip" install --no-cache-dir \
        "requests>=2.32" \
        "pydantic>=2.7" \
        "pyyaml>=6.0" \
        "boto3>=1.34" \
        "duckdb>=1.1" \
        "pyarrow>=17.0" \
        "python-dotenv>=1.0" \
        "tzdata>=2024.1" \
        "dbt-duckdb>=1.8" \
        "dbt-trino>=1.8" \
    && "${PIPELINE_VENV}/bin/python" -c "import duckdb; con = duckdb.connect(); con.execute('INSTALL httpfs;')"
