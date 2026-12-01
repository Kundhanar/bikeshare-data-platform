-- Station dimension.
-- Note: trip files identify stations by short_name (e.g. "6140.05"), while the
-- live feed uses station_id (a UUID). This table holds both so facts from
-- either source can join to it.

select
    station_id,
    short_name,
    station_name,
    lat,
    lon,
    capacity,
    snapshot_at
from {{ ref('stg_stations') }}
