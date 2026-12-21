-- Station history (slowly changing dimension, type 2). Each month a station's
-- name and location are taken from its trips; a new version starts when the
-- name changes. Location is the median of trip start points, so GPS jitter
-- doesn't create versions.
with monthly as (
    select
        start_station_id as station_id,
        source_month,
        mode(start_station_name) as station_name,
        median(start_lat) as lat,
        median(start_lng) as lng,
        count(*) as trips
    from {{ ref('trips') }}
    where start_station_id is not null
    group by all
),
marked as (
    select *,
        case when station_name is distinct from lag(station_name) over (partition by station_id order by source_month)
             then 1 else 0 end as is_new_version
    from monthly
),
versioned as (
    select *, cast(sum(is_new_version) over (partition by station_id order by source_month) as integer) as version
    from marked
)
select
    station_id,
    version,
    any_value(station_name) as station_name,
    median(lat) as lat,
    median(lng) as lng,
    strptime(min(source_month), '%Y%m') as valid_from,
    -- open-ended for the current version
    case when max(source_month) = max(max(source_month)) over (partition by station_id)
         then null else strptime(max(source_month), '%Y%m') + interval 1 month end as valid_to,
    max(source_month) = max(max(source_month)) over (partition by station_id) as is_current,
    sum(trips) as trips
from versioned
group by station_id, version
