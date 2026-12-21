-- Departures and arrivals for every station and every hour it was in service,
-- zero-filled: an hour with no trips is a 0, not a missing row. Model training
-- and the lag features rely on that.
with grid as (
    select s.station_id, s.station_code, s.region, unnest(generate_series(s.active_from, s.active_to, interval 1 hour)) as hour
    from {{ ref('stations') }} s
),
dep as (
    select start_station_id as station_id, date_trunc('hour', started_at) as hour, count(*) as n
    from {{ ref('trips') }} where start_station_id is not null group by all
),
arr as (
    select end_station_id as station_id, date_trunc('hour', ended_at) as hour, count(*) as n
    from {{ ref('trips') }} where end_station_id is not null group by all
)
select
    g.station_id,
    g.station_code,
    g.region,
    g.hour,
    coalesce(dep.n, 0) as departures,
    coalesce(arr.n, 0) as arrivals,
    w.temperature_c,
    w.precipitation_mm,
    w.wind_kmh
from grid g
left join dep on dep.station_id = g.station_id and dep.hour = g.hour
left join arr on arr.station_id = g.station_id and arr.hour = g.hour
left join {{ ref('stg_weather') }} w on w.region = g.region and w.hour = g.hour
