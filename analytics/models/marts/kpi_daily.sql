-- Daily KPIs by session start date (UTC) and device category, from the sessions mart.
-- Rates here are LOOSE (a step counts if it happened anywhere in the session).
-- For the strict, ordered step-by-step funnel, use funnel_daily.
--
-- Bounce (project definition): a session with exactly one page_view event.
--   * Counts page_view EVENTS, so a reload of the same page counts as a second view.
--   * Sessions with zero page_view events are not counted as bounces.
-- To combine days, sum the counts first and divide afterwards.

with s as (

    select
        session_date,
        coalesce(device_category, '(not set)') as device_category,
        (page_view_count = 1) as is_bounce,
        reached_add_to_cart,
        reached_begin_checkout,
        reached_purchase
    from {{ ref('sessions') }}

)

select
    session_date,
    device_category,
    count(*)                                          as sessions,
    countif(is_bounce)                                as bounced_sessions,
    countif(reached_add_to_cart)                      as add_to_cart_sessions,
    countif(reached_begin_checkout)                   as checkout_sessions,
    countif(reached_purchase)                         as purchase_sessions,
    safe_divide(countif(is_bounce), count(*))                as bounce_rate,
    safe_divide(countif(reached_add_to_cart), count(*))      as add_to_cart_rate,
    safe_divide(countif(reached_begin_checkout), count(*))   as checkout_rate,
    safe_divide(countif(reached_purchase), count(*))         as conversion_rate
from s
group by session_date, device_category
