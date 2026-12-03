-- One row per cohort_date and day_offset, and retained never exceeds cohort size.
select cohort_date, day_offset, count(*) as row_count
from {{ ref('retention_cohorts') }}
group by cohort_date, day_offset
having count(*) > 1

union all

select cohort_date, day_offset, 1 as row_count
from {{ ref('retention_cohorts') }}
where retained_visitors > cohort_size
   or retained_visitors < 0
