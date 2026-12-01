FROM apache/airflow:2.10.5-python3.11

# dbt goes in its own virtualenv so its dependencies never clash with Airflow's.
USER root
RUN mkdir -p /opt/dbt-venv && chown airflow:root /opt/dbt-venv
USER airflow
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir "dbt-core==1.8.*" "dbt-postgres==1.8.*"
