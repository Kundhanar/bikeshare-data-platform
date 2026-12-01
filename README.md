# Bike-share Data Platform

An end-to-end data engineering project built on public **Citi Bike (NYC)** data. It combines a
**batch pipeline** for historical trips (millions of rows a month) with a **streaming pipeline**
for live station availability, models both in a dimensional warehouse, and orchestrates
everything with Airflow. All of it runs locally in Docker.

**Stack:** Python · PostgreSQL · dbt · Apache Airflow · Redpanda (Kafka API) · Docker · pytest

```mermaid
flowchart LR
    subgraph Batch
        S3[(Citi Bike monthly<br/>trip zips)] -->|trips_batch.py| RAW_T[raw.trips<br/>partitioned by month]
        GBFS_I[GBFS station_information] -->|station_info.py| RAW_S[raw.station_information_snapshots]
    end
    subgraph Streaming
        GBFS_S[GBFS station_status<br/>every ~30s] -->|gbfs_producer.py| K[[Redpanda topic<br/>station_status]]
        K -->|gbfs_consumer.py| RAW_E[raw.station_status_events]
        K -. invalid .-> DLQ[[DLQ topic + raw.dead_letter]]
        RAW_E -->|5-min windows| W[stream.station_status_5min]
    end
    RAW_T & RAW_S & W --> DBT{{dbt: staging → marts<br/>+ tests}}
    DBT --> M[(fct_trips · dim_station · dim_date<br/>agg_station_daily · station_health_daily)]
    AF[Airflow] -. orchestrates .-> S3 & GBFS_I & DBT
```

## Quick start

Requires Docker Desktop (about 4 GB of RAM free) and `make`.

```bash
# Linux only: let containers write files as your user
echo "AIRFLOW_UID=$(id -u)" > .env

make up                # Postgres warehouse + Airflow (UI: http://localhost:8080, admin/admin)
make load MONTH=2024-01  # download one month (~1-2M trips) and load it
make dbt               # build and test all models

make stream            # start the live pipeline (Redpanda console: http://localhost:8081)
make psql              # look around the warehouse
make test              # unit tests, no Docker needed (pip install -r requirements-dev.txt)
```

To run the full orchestrated version, unpause `bikeshare_batch` in the Airflow UI or run
`make backfill` to load January to March 2024.

Some queries to try after a load:

```sql
-- Stations that lose the most bikes on weekdays (rebalancing candidates)
select station_name, round(avg(net_inflow), 1) as avg_net_inflow
from marts.agg_station_daily a
join marts.dim_date d on d.date_day = a.activity_date
where not d.is_weekend
group by 1 order by 2 limit 10;

-- Stations that were empty longest today (needs the stream running)
select station_name, minutes_empty, minutes_full
from marts.station_health_daily
where local_date = current_date
order by minutes_empty desc limit 10;
```

## Repository layout

```
ingestion/            Python ingestion code
  trips_batch.py      monthly trip download + idempotent partition load
  station_info.py     station reference snapshots
  gbfs_producer.py    live feed -> Kafka topic
  gbfs_consumer.py    Kafka -> warehouse, DLQ, windowed aggregates
  events.py           event schema + validation (pure, unit tested)
  windowing.py        event-time tumbling windows + watermark (pure, unit tested)
airflow/dags/         bikeshare_batch DAG
dbt/bikeshare/        staging and mart models, schema tests, custom tests
warehouse/init/       DDL: schemas, partitioned raw table, stream tables
tests/                pytest unit tests
```

## Design decisions (the interview talking points)

**1. Idempotent batch loads.** `raw.trips` is range-partitioned by source month. Loading a month
truncates that partition and copies the new data in **one transaction**. Re-running a month
never creates duplicates, and a failed run leaves the previous data in place. That makes
Airflow retries and backfills safe.

**2. Fast bulk loading.** Files are streamed out of the zip straight into Postgres `COPY`,
with no pandas and no unzipping to disk, so memory use stays flat whatever the file size.

**3. Schema-drift protection.** The CSV header is checked against the expected columns before
loading. Citi Bike has changed its format before (2021), and this makes the pipeline fail
loudly instead of loading shifted columns.

**4. Raw → staging → marts.** Raw tables keep source data as text, exactly as received.
Typing, cleaning and deduplication happen in dbt staging views. Marts are a star schema:
`fct_trips` plus `dim_station` and `dim_date`.

**5. Incremental fact table.** `fct_trips` only processes rows loaded since its last run (by
`_loaded_at`) and uses `delete+insert` on `ride_id`. A corrected month that gets reloaded
flows through automatically.

**6. Effectively-once streaming.** The consumer commits Kafka offsets *only after* the database
transaction commits (at-least-once delivery), and every write is idempotent
(`ON CONFLICT` on natural keys). Replays after a crash can't double count.

**7. Event time, watermarks and late data.** Windows are based on when the feed was
published, not when the message arrived. A watermark (max event time minus 2 minutes
allowed lateness) decides when a 5-minute window is closed. Window aggregates are
**recomputed from the deduplicated events table** instead of being kept in memory, so a
late event triggers a recompute of its window rather than being lost.

**8. Dead-letter queue.** Events that fail validation go to a DLQ topic and to
`raw.dead_letter` with the error message, so one bad record never stops the stream.

**9. Data quality as code.** dbt tests cover uniqueness, nulls, accepted values,
referential integrity and a custom guardrail that warns if more than 5% of trips have
implausible durations. Source freshness checks warn when the stream goes quiet.

**10. A real-world data quirk.** Trip files identify stations by `short_name`
(e.g. `6140.05`), while the live feed uses a UUID `station_id`. `dim_station` holds both
so the batch and streaming worlds can be joined. Trips at stations that have since been
removed keep a null key (tested at warn level) instead of being dropped.

## Moving it to Google Cloud

The design maps one-to-one onto managed GCP services:

| Local | GCP |
|---|---|
| Postgres warehouse | BigQuery (partition `fct_trips` by `started_date`, cluster by station) |
| `raw.trips` partitions | GCS landing bucket + BigQuery load jobs / external tables |
| Redpanda topic | Pub/Sub topic + dead-letter topic |
| `gbfs_consumer.py` | Dataflow job in Apache Beam (Python), `FixedWindows` + allowed lateness |
| Airflow in Docker | Cloud Composer |
| `gbfs_producer.py` | Cloud Run job + Cloud Scheduler |
| dbt-postgres | dbt-bigquery (same models, small SQL dialect changes) |

## Roadmap

- [ ] Station history as an SCD type 2 dimension (dbt snapshot)
- [ ] Hourly demand forecast per station (Python ML) feeding a rebalancing recommendation
- [ ] Dashboard (Metabase or Looker Studio)
- [ ] CI: GitHub Actions running `pytest`, `ruff` and `dbt build` against a throwaway Postgres
- [ ] Terraform for the GCP version

## Data sources

- Trip history: https://citibikenyc.com/system-data (monthly files at s3.amazonaws.com/tripdata)
- Live feeds (GBFS): https://gbfs.citibikenyc.com/gbfs/gbfs.json

Data is provided by Lyft Bikes and Scooters, LLC under the Citi Bike data license agreement.
