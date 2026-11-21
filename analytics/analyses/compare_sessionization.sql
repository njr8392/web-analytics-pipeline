with mine as (
    select count(distinct session_id) as my_sessions
    from {{ ref('int_events_sessionized') }}
),

ga4 as (
    select count(distinct concat(user_pseudo_id, '-', cast(ga_session_id as string))) as ga4_sessions
    from {{ ref('stg_events') }}
    where ga_session_id is not null
)

select my_sessions, ga4_sessions, safe_divide(my_sessions, ga4_sessions) as ratio
from mine, ga4
