with per_my_session as (
    select
        session_id,
        count(distinct ga_session_id) as ga4_ids_inside
    from {{ ref('int_events_sessionized') }}
    group by 1
)

select
    case
        when ga4_ids_inside = 0 then '0 (no GA4 id)'
        when ga4_ids_inside = 1 then '1 (clean match)'
        else '2+ (I merged GA4 sessions)'
    end as bucket,
    count(*) as my_sessions,
    safe_divide(count(*), sum(count(*)) over ()) as share
from per_my_session
group by 1
order by 1
