.PHONY: up stream down reset load backfill dbt test lint psql

MONTH ?= 2024-01

up:            ## Start warehouse + Airflow
	docker compose up -d --build

stream:        ## Also start Redpanda, producer, consumer and console
	docker compose --profile streaming up -d --build

down:
	docker compose --profile streaming down

reset:         ## Delete all data and start from scratch
	docker compose --profile streaming down -v

load:          ## Load one month by hand: make load MONTH=2024-02
	docker compose exec airflow-scheduler python -m ingestion.station_info
	docker compose exec airflow-scheduler python -m ingestion.trips_batch --month $(MONTH)

backfill:      ## Run the Airflow DAG for Jan-Mar 2024
	docker compose exec airflow-scheduler airflow dags backfill -s 2024-01-10 -e 2024-03-10 bikeshare_batch

dbt:           ## Build and test all dbt models
	docker compose exec airflow-scheduler /opt/dbt-venv/bin/dbt build \
		--project-dir /opt/airflow/dbt/bikeshare --profiles-dir /opt/airflow/dbt/bikeshare --target docker

test:          ## Unit tests (no Docker needed)
	python -m pytest -q

lint:
	ruff check ingestion tests airflow

psql:
	docker compose exec warehouse psql -U bikeshare -d bikeshare
