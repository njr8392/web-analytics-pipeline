-- Daily acquisition cohorts and "active on exactly day N" retention.
--
-- Cohort: new visitors (see int_new_visitors) grouped by the UTC date of their
-- first session. A visitor is retained on day N if they started at least one
-- session exactly N days after cohort_date (day 0 is the first visit, so
-- day-0 retention is 100% by construction).
--
-- Only observable cells are kept: cohort_date + day_offset must not be later
-- than the last date in the data. Otherwise a late cohort would show 0% for
-- days that have not happened yet.
--
-- Counts are the source of truth. To pool cohorts, sum retained_visitors and
-- cohort_size, then divide; do not average the rates.

with bounds as (

    select
        min(session_date) as min_date,
        max(session_date) as max_date
    from {{ ref('sessions') }}

),

cohorts as (

    select user_pseudo_id, cohort_date
    from {{ ref('int_new_visitors') }}

),

cohort_sizes as (

    select cohort_date, count(*) as cohort_size
    from cohorts
    group by cohort_date

),

activity as (

    select distinct user_pseudo_id, session_date
    from {{ ref('sessions') }}

),

returns as (

    select
        c.cohort_date,
        date_diff(a.session_date, c.cohort_date, day)   as day_offset,
        count(distinct c.user_pseudo_id)                as retained_visitors
    from cohorts as c
    inner join activity as a
        on a.user_pseudo_id = c.user_pseudo_id
       and a.session_date >= c.cohort_date
    group by c.cohort_date, day_offset

),

grid as (

    select
        s.cohort_date,
        s.cohort_size,
        day_offset
    from cohort_sizes as s
    cross join bounds as b
    cross join unnest(generate_array(0, date_diff(b.max_date, b.min_date, day))) as day_offset
    where date_add(s.cohort_date, interval day_offset day) <= b.max_date

)

select
    g.cohort_date,
    g.day_offset,
    g.cohort_size,
    coalesce(r.retained_visitors, 0)                                as retained_visitors,
    safe_divide(coalesce(r.retained_visitors, 0), g.cohort_size)    as retention_rate
from grid as g
left join returns as r
    on r.cohort_date = g.cohort_date
   and r.day_offset = g.day_offset
