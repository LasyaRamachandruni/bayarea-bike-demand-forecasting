-- Every bronze row once, with the list of rules it breaks (empty = valid) and
-- whether it's a repeat of a ride already seen. trips and trips_quarantine
-- split this table, so every bronze row lands in exactly one of them.
with checked as (
    select
        *,
        date_diff('second', started_at, ended_at) as duration_s,
        list_filter([
            case when ride_id is null then 'missing_ride_id' end,
            case when started_at is null or ended_at is null then 'missing_time' end,
            case when ended_at <= started_at then 'ends_before_start' end,
            case when date_diff('second', started_at, ended_at) > {{ var('max_trip_hours') }} * 3600 then 'longer_than_24h' end,
            case when start_lat is null or start_lng is null then 'missing_location' end,
            case when start_lat not between {{ var('min_lat') }} and {{ var('max_lat') }}
                   or start_lng not between {{ var('min_lng') }} and {{ var('max_lng') }} then 'outside_bay_area' end
        ], x -> x is not null) as failed_rules,
        -- A ride delivered twice (same file or a republished month): keep the latest load.
        row_number() over (partition by ride_id order by loaded_at desc, source_file desc) as copy_number
    from {{ ref('stg_trips') }}
)
select
    *,
    case when copy_number > 1 and ride_id is not null
         then list_append(failed_rules, 'duplicate') else failed_rules end as rules_broken
from checked
