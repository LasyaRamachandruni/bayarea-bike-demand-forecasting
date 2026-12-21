select
    region,
    cast(hour as timestamp)        as hour,
    cast(temperature_c as double)  as temperature_c,
    cast(precipitation_mm as double) as precipitation_mm,
    cast(wind_kmh as double)       as wind_kmh
from read_parquet('{{ var("lake") }}/bronze/weather/*/*.parquet', hive_partitioning = false)
-- one row per region-hour; the autumn DST change repeats an hour in local time
qualify row_number() over (partition by region, hour order by hour) = 1
