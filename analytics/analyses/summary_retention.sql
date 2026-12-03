-- Pooled retention at common checkpoints. Only cohorts old enough to be observed
-- at each checkpoint are included, so cohorts_included shrinks as day_offset grows.
select
    day_offset,
    count(*)                                               as cohorts_included,
    sum(cohort_size)                                       as new_visitors,
    sum(retained_visitors)                                 as retained_visitors,
    round(safe_divide(sum(retained_visitors), sum(cohort_size)), 4) as retention_rate
from {{ ref('retention_cohorts') }}
where day_offset in (0, 1, 3, 7, 14, 21, 28)
group by day_offset
order by day_offset
