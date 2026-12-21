-- Every bronze row is in exactly one of trips or trips_quarantine.
-- Returns a row (= test failure) if the counts don't add up.
with counts as (
    select
        (select count(*) from {{ ref('stg_trips') }}) as bronze,
        (select count(*) from {{ ref('trips') }}) as silver,
        (select count(*) from {{ ref('trips_quarantine') }}) as quarantined
)
select * from counts where bronze <> silver + quarantined
