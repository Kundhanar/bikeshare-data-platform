-- Runs once, on first start of the warehouse container (database: bikeshare).

CREATE SCHEMA IF NOT EXISTS raw;     -- untouched source data
CREATE SCHEMA IF NOT EXISTS stream;  -- outputs of the streaming job

-- Shape of the CSV columns, all text. Used as a template for the load's temp table.
CREATE TABLE raw.trips_landing (
    ride_id            text,
    rideable_type      text,
    started_at         text,
    ended_at           text,
    start_station_name text,
    start_station_id   text,
    end_station_name   text,
    end_station_id     text,
    start_lat          text,
    start_lng          text,
    end_lat            text,
    end_lng            text,
    member_casual      text
);

-- Trips, range-partitioned by source month. Partitions are created by the loader.
-- Reloading a month = TRUNCATE one partition, which is what makes loads idempotent.
CREATE TABLE raw.trips (
    LIKE raw.trips_landing,
    _source_month date        NOT NULL,
    _source_file  text        NOT NULL,
    _loaded_at    timestamptz NOT NULL DEFAULT now()
) PARTITION BY RANGE (_source_month);

-- Full JSON snapshots of the station_information feed (history is kept).
CREATE TABLE raw.station_information_snapshots (
    snapshot_id       bigserial PRIMARY KEY,
    payload           jsonb       NOT NULL,
    feed_last_updated timestamptz,
    fetched_at        timestamptz NOT NULL DEFAULT now()
);

-- Every station-status observation from the stream. The primary key dedupes replays.
CREATE TABLE raw.station_status_events (
    station_id           text        NOT NULL,
    observed_at          timestamptz NOT NULL,
    num_bikes_available  integer     NOT NULL,
    num_ebikes_available integer,
    num_docks_available  integer     NOT NULL,
    is_renting           boolean     NOT NULL,
    is_returning         boolean     NOT NULL,
    last_reported        timestamptz,
    ingested_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (station_id, observed_at)
);
CREATE INDEX ON raw.station_status_events (observed_at);

-- Messages that failed validation, kept for inspection and replay.
CREATE TABLE raw.dead_letter (
    id          bigserial PRIMARY KEY,
    topic       text,
    partition   integer,
    "offset"    bigint,
    payload     text,
    error       text,
    received_at timestamptz NOT NULL DEFAULT now()
);

-- 5-minute tumbling-window aggregates per station, upserted by the consumer.
CREATE TABLE stream.station_status_5min (
    station_id     text        NOT NULL,
    window_start   timestamptz NOT NULL,
    window_end     timestamptz NOT NULL,
    samples        integer     NOT NULL,
    avg_bikes      numeric,
    min_bikes      integer,
    avg_docks      numeric,
    min_docks      integer,
    pct_time_empty numeric,
    pct_time_full  numeric,
    computed_at    timestamptz NOT NULL,
    PRIMARY KEY (station_id, window_start)
);
