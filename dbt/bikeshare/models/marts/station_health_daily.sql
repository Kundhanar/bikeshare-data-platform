-- Daily station health from the streaming aggregates:
-- how long each station sat with no bikes (empty) or no free docks (full).

with windows as (
    select
        station_id,
        (window_start at time zone 'America/New_York')::date as local_date,
        pct_time_empty,
        pct_time_full,
        avg_bikes,
        extract(epoch from (window_end - window_start)) / 60.0 as window_minutes
    from {{ source('stream', 'station_status_5min') }}
)

select
    w.station_id,
    s.short_name,
    s.station_name,
    s.capacity,
    w.local_date,
    count(*)                                                  as windows_observed,
    round(sum(w.pct_time_empty * w.window_minutes), 1)        as minutes_empty,
    round(sum(w.pct_time_full * w.window_minutes), 1)         as minutes_full,
    round(avg(w.avg_bikes), 2)                                as avg_bikes_available
from windows w
left join {{ ref('dim_station') }} s on s.station_id = w.station_id
group by 1, 2, 3, 4, 5
