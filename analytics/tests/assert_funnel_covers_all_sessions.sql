-- Fails (returns a row) if funnel_daily does not account for every session in the sessions mart.
select
    f.sessions_in_funnel,
    s.sessions_total
from (select sum(sessions) as sessions_in_funnel from {{ ref('funnel_daily') }}) as f
cross join (select count(*) as sessions_total from {{ ref('sessions') }}) as s
where f.sessions_in_funnel != s.sessions_total
