-- Stations from the most recent station_information snapshot.

with latest as (
    select payload, fetched_at
    from {{ source('raw', 'station_information_snapshots') }}
    order by fetched_at desc
    limit 1
)

select
    s ->> 'station_id'                  as station_id,
    s ->> 'short_name'                  as short_name,
    s ->> 'name'                        as station_name,
    (s ->> 'lat')::double precision     as lat,
    (s ->> 'lon')::double precision     as lon,
    (s ->> 'capacity')::integer         as capacity,
    latest.fetched_at                   as snapshot_at
from latest
cross join lateral jsonb_array_elements(latest.payload -> 'data' -> 'stations') as s
