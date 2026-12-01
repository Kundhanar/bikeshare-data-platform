{{
    config(
        materialized='incremental',
        unique_key='ride_id',
        incremental_strategy='delete+insert',
        indexes=[
            {'columns': ['started_date']},
            {'columns': ['start_station_id']},
        ]
    )
}}

-- Trip fact table. Incremental: only rows loaded since the last run are processed.
-- A reloaded month gets a new _loaded_at, so corrections flow through automatically.

with trips as (
    select * from {{ ref('stg_trips') }}
    {% if is_incremental() %}
    where loaded_at > (select coalesce(max(loaded_at), '1900-01-01') from {{ this }})
    {% endif %}
),

stations as (
    select station_id, short_name from {{ ref('dim_station') }}
)

select
    t.ride_id,
    t.rideable_type,
    t.member_casual,
    t.started_at,
    t.ended_at,
    t.started_date,
    t.ended_date,
    t.duration_seconds,
    t.duration_seconds < 60 or t.duration_seconds > 86400   as is_suspect_duration,
    t.start_station_id,
    ss.station_id                                          as start_station_key,
    t.end_station_id,
    es.station_id                                          as end_station_key,
    t.start_station_name,
    t.end_station_name,
    t.source_month,
    t.loaded_at
from trips t
left join stations ss on ss.short_name = t.start_station_id
left join stations es on es.short_name = t.end_station_id
