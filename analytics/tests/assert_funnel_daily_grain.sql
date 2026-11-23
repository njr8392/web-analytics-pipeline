-- Fails (returns rows) if funnel_daily has more than one row per date and device category.
select session_date, device_category, count(*) as row_count
from {{ ref('funnel_daily') }}
group by session_date, device_category
having count(*) > 1
