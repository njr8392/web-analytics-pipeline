with ordered as (
    select
        session_id,
        ga_session_id,
        event_name,
        event_ts,
        seconds_since_prev_event,
        lag(ga_session_id) over (
            partition by session_id order by event_ts, event_name
        ) as prev_ga_session_id
    from {{ ref('int_events_sessionized') }}
    where ga_session_id is not null
)

select
    case
        when seconds_since_prev_event < 60 then 'under 1 min'
        when seconds_since_prev_event < 300 then '1-5 min'
        else '5-30 min'
    end as gap_at_ga4_boundary,
    count(*) as boundaries
from ordered
where prev_ga_session_id is not null
  and ga_session_id != prev_ga_session_id
group by 1
order by 1
