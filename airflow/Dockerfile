FROM apache/airflow:2.10.5

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

RUN python -m venv /opt/dbt-venv \
    && chown -R airflow:0 /opt/dbt-venv

USER airflow

RUN /opt/dbt-venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/dbt-venv/bin/pip install --no-cache-dir "dbt-redshift==1.9.0"

ENV PATH="/opt/dbt-venv/bin:${PATH}"