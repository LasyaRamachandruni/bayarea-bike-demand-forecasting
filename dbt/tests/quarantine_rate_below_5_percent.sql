-- More than 5% of a month quarantined means something changed at the source.
select source_month, count(*) filter (where len(rules_broken) > 0) * 1.0 / count(*) as quarantined_share
from {{ ref('trips_checked') }}
group by source_month
having count(*) filter (where len(rules_broken) > 0) * 1.0 / count(*) > 0.05
