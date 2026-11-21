with ordered as (
    select
        ga_session_id,
        seconds_since_prev_event,
        lag(ga_session_id) over (
            partition by user_pseudo_id
            order by event_ts, event_name
        ) as prev_ga_session_id
    from {{ ref('int_events_sessionized') }}
)

select
    case
        when ga_session_id = prev_ga_session_id then 'GA4: same session'
        else 'GA4: new session'
    end as ga4_view,
    case
        when seconds_since_prev_event < 60 then 'a: under 1 min'
        when seconds_since_prev_event < 300 then 'b: 1-5 min'
        when seconds_since_prev_event < 600 then 'c: 5-10 min'
        when seconds_since_prev_event < 1200 then 'd: 10-20 min'
        when seconds_since_prev_event <= 1800 then 'e: 20-30 min'
        else 'f: over 30 min'
    end as gap_bucket,
    count(*) as events
from ordered
where ga_session_id is not null
  and prev_ga_session_id is not null
group by 1, 2
order by 1, 2
