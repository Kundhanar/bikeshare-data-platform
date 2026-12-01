-- Daily departures and arrivals per station.
-- net_inflow < 0 means the station is draining bikes, a rebalancing signal.

with departures as (
    select start_station_id as station_short_name,
           max(start_station_name) as station_name,
           started_date as activity_date,
           count(*) as trips_started,
           count(*) filter (where member_casual = 'member') as member_trips_started
    from {{ ref('fct_trips') }}
    where start_station_id is not null
    group by 1, 3
),

arrivals as (
    select end_station_id as station_short_name,
           max(end_station_name) as station_name,
           ended_date as activity_date,
           count(*) as trips_ended
    from {{ ref('fct_trips') }}
    where end_station_id is not null
    group by 1, 3
)

select
    coalesce(d.station_short_name, a.station_short_name)  as station_short_name,
    coalesce(d.station_name, a.station_name)              as station_name,
    coalesce(d.activity_date, a.activity_date)            as activity_date,
    coalesce(d.trips_started, 0)                          as trips_started,
    coalesce(d.member_trips_started, 0)                   as member_trips_started,
    coalesce(a.trips_ended, 0)                            as trips_ended,
    coalesce(a.trips_ended, 0) - coalesce(d.trips_started, 0) as net_inflow
from departures d
full outer join arrivals a
    on a.station_short_name = d.station_short_name
   and a.activity_date = d.activity_date
