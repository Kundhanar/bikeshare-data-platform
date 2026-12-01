-- Typed, cleaned and deduplicated trips. One row per ride_id.
-- Timestamps in the source are New York local time without an offset.

with source as (
    select * from {{ source('raw', 'trips') }}
),

typed as (
    select
        ride_id,
        rideable_type,
        nullif(started_at, '')::timestamp            as started_at,
        nullif(ended_at, '')::timestamp              as ended_at,
        nullif(start_station_id, '')                 as start_station_id,
        nullif(start_station_name, '')               as start_station_name,
        nullif(end_station_id, '')                   as end_station_id,
        nullif(end_station_name, '')                 as end_station_name,
        nullif(start_lat, '')::double precision      as start_lat,
        nullif(start_lng, '')::double precision      as start_lng,
        nullif(end_lat, '')::double precision        as end_lat,
        nullif(end_lng, '')::double precision        as end_lng,
        member_casual,
        _source_month                                as source_month,
        _loaded_at                                   as loaded_at
    from source
    where nullif(ride_id, '') is not null
),

deduped as (
    select
        *,
        row_number() over (partition by ride_id order by loaded_at desc) as rn
    from typed
)

select
    ride_id,
    rideable_type,
    started_at,
    ended_at,
    started_at::date                                        as started_date,
    ended_at::date                                          as ended_date,
    extract(epoch from (ended_at - started_at))::integer    as duration_seconds,
    start_station_id,
    start_station_name,
    end_station_id,
    end_station_name,
    start_lat,
    start_lng,
    end_lat,
    end_lng,
    member_casual,
    source_month,
    loaded_at
from deduped
where rn = 1
