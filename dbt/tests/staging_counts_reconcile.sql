select runs.business_day
from {{ source('staging', 'runs') }} as runs
left join {{ source('staging', 'events') }} as events using (business_day)
group by runs.business_day, runs.unique_events
having count(events.event_id) <> runs.unique_events