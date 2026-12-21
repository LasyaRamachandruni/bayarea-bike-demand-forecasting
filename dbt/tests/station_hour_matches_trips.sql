-- Gold adds back up to silver: every departure from a station is counted once.
select *
from (
    select
        (select count(*) from {{ ref('trips') }} where start_station_id is not null) as trips_from_stations,
        (select sum(departures) from {{ ref('station_hour') }}) as departures
)
where trips_from_stations <> departures
