-- Day 0 is the first visit, so every cohort member must be active on day 0.
select *
from {{ ref('retention_cohorts') }}
where day_offset = 0
  and retained_visitors != cohort_size
