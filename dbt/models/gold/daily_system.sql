-- One row per day and region, for the report and for sanity checks.
select
    date_trunc('day', hour) as day,
    region,
    sum(departures) as departures,
    sum(arrivals) as arrivals,
    count(distinct station_id) as active_stations,
    avg(temperature_c) as avg_temperature_c,
    sum(precipitation_mm) / count(distinct station_id) as precipitation_mm
from {{ ref('station_hour') }}
group by all
