-- How many visitors qualify as "new", and is first_visit behaving as assumed?
with firsts as (
    select user_pseudo_id, min(session_number) as first_visit_session_number
    from {{ ref('int_events_sessionized') }}
    where event_name = 'first_visit'
    group by user_pseudo_id
)
select
    (select count(*) from {{ ref('customers') }})                                  as all_visitors,
    (select count(*) from {{ ref('int_new_visitors') }})                           as new_visitors,
    (select count(*) from firsts)                                                  as visitors_with_first_visit_event,
    (select count(*) from firsts where first_visit_session_number > 1)             as first_visit_not_in_first_session,
    (select countif(cohort_size < 100) from {{ ref('retention_cohorts') }} where day_offset = 0) as small_cohorts
