-- Rows kept out of silver, with the reasons. Nothing is dropped silently.
select
    ride_id, started_at, ended_at, start_station_id, start_lat, start_lng,
    rules_broken, source_month, source_file, loaded_at
from {{ ref('trips_checked') }}
where len(rules_broken) > 0
