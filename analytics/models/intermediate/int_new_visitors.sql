-- New visitors: users whose first session in the loaded range contains a
-- GA4 `first_visit` event. Only these users are put into retention cohorts,
-- because for everyone else we cannot tell whether they are new or were
-- already around before the range started.
--
-- Grain: one row per user_pseudo_id. cohort_date is the UTC date the first
-- session started.

with first_sessions as (

    select
        user_pseudo_id,
        session_id,
        date(min(event_ts))                         as cohort_date,
        countif(event_name = 'first_visit') > 0     as has_first_visit
    from {{ ref('int_events_sessionized') }}
    where session_number = 1
    group by user_pseudo_id, session_id

)

select
    user_pseudo_id,
    session_id as first_session_id,
    cohort_date
from first_sessions
where has_first_visit
