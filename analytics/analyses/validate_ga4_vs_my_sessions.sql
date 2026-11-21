with per_ga4_session as (
    select
        user_pseudo_id,
        ga_session_id,
        count(distinct session_id) as my_sessions_spanned
    from {{ ref('int_events_sessionized') }}
    where ga_session_id is not null
    group by 1, 2
)

select
    case
        when my_sessions_spanned = 1 then '1 (clean match)'
        else '2+ (I split a GA4 session)'
    end as bucket,
    count(*) as ga4_sessions,
    safe_divide(count(*), sum(count(*)) over ()) as share
from per_ga4_session
group by 1
order by 1
