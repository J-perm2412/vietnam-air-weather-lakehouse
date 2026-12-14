FROM python:3.12-slim-bookworm

ENV SPARK_CONF_DIR=/opt/spark/conf
ENV PYTHONPATH=/opt/project

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        curl \
        procps \
    && rm -rf /var/lib/apt/lists/*

RUN mkdir -p /opt/spark/jars /opt/spark/conf \
    && curl -fSL \
        https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.6.1/iceberg-spark-runtime-3.5_2.12-1.6.1.jar \
        -o /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.6.1.jar \
    && curl -fSL \
        https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.6.1/iceberg-aws-bundle-1.6.1.jar \
        -o /opt/spark/jars/iceberg-aws-bundle-1.6.1.jar \
    && curl -fSL \
        https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
        -o /opt/spark/jars/hadoop-aws-3.3.4.jar \
    && curl -fSL \
        https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
        -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar

RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir \
        "pyspark==3.5.3" \
        "requests>=2.32" \
        "pydantic>=2.7" \
        "pyyaml>=6.0" \
        "boto3>=1.34" \
        "python-dotenv>=1.0" \
        "tzdata>=2024.1"

COPY docker/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

WORKDIR /opt/project
