{{ config(materialized='view') }}

-- Sessionization from scratch: a new session starts when a user's previous
-- event was more than 30 minutes earlier (or there is no previous event).

with events as (

    select *
    from {{ ref('stg_events') }}
    {% if var('exclude_user_engagement', false) %}
    where event_name != 'user_engagement'
    {% endif %}

),

with_gaps as (

    select
        *,
        timestamp_diff(
            event_ts,
            lag(event_ts) over (
                partition by user_pseudo_id
                order by event_ts, event_name
            ),
            second
        ) as seconds_since_prev_event
    from events

),

flagged as (

    select
        *,
        case
            when seconds_since_prev_event is null then 1
            when seconds_since_prev_event > 1800 then 1
            else 0
        end as is_new_session
    from with_gaps

),

numbered as (

    select
        *,
        sum(is_new_session) over (
            partition by user_pseudo_id
            order by event_ts, event_name
            rows between unbounded preceding and current row
        ) as session_number
    from flagged

)

select
    *,
    concat(user_pseudo_id, '-', cast(session_number as string)) as session_id
from numbered
