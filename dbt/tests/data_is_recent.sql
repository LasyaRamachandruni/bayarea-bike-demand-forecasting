-- Lyft publishes each month within the first week or two of the next one, so
-- trips older than 75 days mean the pipeline stopped getting new files.
-- A warning, not an error: old data still builds (and the demo data is old).
{{ config(severity='warn') }}
select max(started_at) as last_trip, current_date as today
from {{ ref('trips') }}
having max(started_at) < current_date - interval 75 day
