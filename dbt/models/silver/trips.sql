-- Valid, de-duplicated trips. Dockless e-bike trips (no station) are valid
-- trips; they just don't count toward any station's demand.
select
    ride_id, rideable_type, started_at, ended_at, duration_s,
    start_station_id, start_station_name, end_station_id, end_station_name,
    start_lat, start_lng, end_lat, end_lng, member_casual, source_month, source_file
from {{ ref('trips_checked') }}
where len(rules_broken) = 0
