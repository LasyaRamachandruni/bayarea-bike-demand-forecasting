-- One row per station: current name and location, nearest weather region,
-- and the hours it was in service (first to last trip, whole days, never past
-- the end of the data).
with data_end as (
    -- the last day the trip files cover; a ride that ends after midnight on that
    -- day must not stretch any station into a day with no data (it'd be all zeros)
    select date_trunc('day', max(started_at)) as last_day from {{ ref('trips') }}
),
bounds as (
    select station_id,
        date_trunc('day', min(t)) as active_from,
        least(date_trunc('day', max(t)), (select last_day from data_end)) + interval 23 hour as active_to
    from (
        select start_station_id as station_id, started_at as t from {{ ref('trips') }} where start_station_id is not null
        union all
        select end_station_id, ended_at from {{ ref('trips') }} where end_station_id is not null
    )
    group by station_id
),
current as (
    select station_id, station_name, lat, lng from {{ ref('dim_station') }} where is_current
),
regions(region, rlat, rlng) as (
    values ('san_francisco', 37.7749, -122.4194), ('east_bay', 37.8044, -122.2712), ('san_jose', 37.3382, -121.8863)
)
select
    b.station_id,
    c.station_name,
    c.lat,
    c.lng,
    (select r.region from regions r order by (c.lat - r.rlat) ^ 2 + (c.lng - r.rlng) ^ 2 limit 1) as region,
    b.active_from,
    b.active_to,
    dense_rank() over (order by b.station_id) as station_code
from bounds b
join current c using (station_id)
