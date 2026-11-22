-- Fails (returns a row) if the sessions mart does not account for every event
-- in int_events_sessionized: no events dropped, none double-counted.
select
    s.events_in_sessions,
    e.events_total
from (select sum(event_count) as events_in_sessions from {{ ref('sessions') }}) as s
cross join (select count(*) as events_total from {{ ref('int_events_sessionized') }}) as e
where s.events_in_sessions != e.events_total
