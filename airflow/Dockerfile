# Local Airflow image: Java 17 for Spark, plus the project dependencies.
FROM apache/airflow:2.10.5-python3.12

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*
USER airflow

# Installed at build time so a DAG task does not download Spark or dbt on every run.
# The source tree is mounted at runtime; this install only pins the third-party packages.
COPY pyproject.toml uv.lock /opt/mdlake-deps/
RUN pip install --no-cache-dir uv \
    && cd /opt/mdlake-deps && uv export --frozen --no-dev --no-emit-project -o /tmp/requirements.txt \
    && pip install --no-cache-dir -r /tmp/requirements.txt
