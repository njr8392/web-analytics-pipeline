-- One row per session, built from int_events_sessionized
-- (30-minute inactivity rule, user_engagement events included).
--
-- Funnel flags mean "this step happened at some point in the session".
-- They do not check step order; an ordered funnel is built in funnel_daily.

with events as (

    select * from {{ ref('int_events_sessionized') }}

)

select
    session_id,
    any_value(user_pseudo_id)                              as user_pseudo_id,
    any_value(session_number)                              as user_session_number,

    -- timing (UTC, same clock as event_ts)
    min(event_ts)                                          as session_start_ts,
    max(event_ts)                                          as session_end_ts,
    date(min(event_ts))                                    as session_date,
    timestamp_diff(max(event_ts), min(event_ts), second)   as duration_seconds,

    -- volume
    count(*)                                               as event_count,
    countif(event_name = 'page_view')                      as page_view_count,

    -- engaged time: engagement_time_msec appears on many event types, so sum it
    -- across the whole session (null when absent, hence the coalesce)
    coalesce(sum(engagement_time_msec), 0) / 1000.0        as engaged_seconds,

    -- attributes: first non-null value in the session
    array_agg(device_category ignore nulls
              order by event_ts limit 1)[safe_offset(0)]   as device_category,
    array_agg(country ignore nulls
              order by event_ts limit 1)[safe_offset(0)]   as country,

    -- NOTE: these come from the GA4 traffic_source fields, which I believe hold the
    -- user's first-touch acquisition source, not the current session's source.
    -- Named accordingly; verify against the schema before reporting on them.
    array_agg(traffic_source ignore nulls
              order by event_ts limit 1)[safe_offset(0)]   as first_touch_source,
    array_agg(traffic_medium ignore nulls
              order by event_ts limit 1)[safe_offset(0)]   as first_touch_medium,

    -- funnel flags (reached at any point in the session)
    countif(event_name = 'view_item') > 0                  as reached_view_item,
    countif(event_name = 'add_to_cart') > 0                as reached_add_to_cart,
    countif(event_name = 'begin_checkout') > 0             as reached_begin_checkout,
    countif(event_name = 'add_shipping_info') > 0          as reached_add_shipping_info,
    countif(event_name = 'add_payment_info') > 0           as reached_add_payment_info,
    countif(event_name = 'purchase') > 0                   as reached_purchase,

    -- raw count, not orders: purchase events may be duplicated (not yet checked)
    countif(event_name = 'purchase')                       as purchase_event_count,

    -- validation against GA4: ideally 1 for almost every session
    count(distinct ga_session_id)                          as ga4_session_ids_inside

from events
group by session_id
