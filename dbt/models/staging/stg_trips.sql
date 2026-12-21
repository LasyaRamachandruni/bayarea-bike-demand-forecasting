-- Bronze trips with types applied. Nothing is filtered here: a value that
-- doesn't parse becomes NULL, and the silver rules decide what that means.
select
    nullif(trim(ride_id), '')                         as ride_id,
    nullif(trim(rideable_type), '')                   as rideable_type,
    try_cast(nullif(started_at, '') as timestamp)     as started_at,
    try_cast(nullif(ended_at, '') as timestamp)       as ended_at,
    nullif(trim(start_station_id), '')                as start_station_id,
    nullif(trim(start_station_name), '')              as start_station_name,
    nullif(trim(end_station_id), '')                  as end_station_id,
    nullif(trim(end_station_name), '')                as end_station_name,
    try_cast(nullif(start_lat, '') as double)         as start_lat,
    try_cast(nullif(start_lng, '') as double)         as start_lng,
    try_cast(nullif(end_lat, '') as double)           as end_lat,
    try_cast(nullif(end_lng, '') as double)           as end_lng,
    nullif(trim(member_casual), '')                   as member_casual,
    source_file,
    loaded_at,
    cast(month as varchar)                            as source_month
from read_parquet('{{ var("lake") }}/bronze/trips/*/*.parquet', hive_partitioning = true)
