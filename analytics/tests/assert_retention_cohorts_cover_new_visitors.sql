-- Cohort sizes (read at day 0) must add up to the number of new visitors.
with cohorts as (
    select sum(cohort_size) as total
    from {{ ref('retention_cohorts') }}
    where day_offset = 0
),
visitors as (
    select count(*) as total from {{ ref('int_new_visitors') }}
)
select c.total as cohort_total, v.total as visitor_total
from cohorts as c
cross join visitors as v
where c.total != v.total
