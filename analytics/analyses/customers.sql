-- One row per visitor (user_pseudo_id), built from the sessions mart.
--
-- IMPORTANT: user_pseudo_id is a browser/device identifier, not a person. The same
-- person on two devices, or after clearing cookies, counts as two "customers".
-- It is also only seen within the loaded date range, so first_seen_* is "first seen in
-- the data", not the customer's true first visit.
--
-- purchase_session_count counts sessions with a purchase event. order_count and
-- revenue_usd come from int_purchases, which collapses duplicate purchase events by
-- transaction_id. Orders with zero or null revenue add to order_count but not to revenue.

with s as (

    select * from {{ ref('sessions') }}

),

orders as (

    select
        user_pseudo_id,
        count(*)                          as order_count,
        sum(purchase_revenue_usd)         as revenue_usd,
        countif(coalesce(purchase_revenue_usd, 0) = 0) as orders_without_revenue
    from {{ ref('int_purchases') }}
    group by user_pseudo_id

),

per_user as (

    select
        user_pseudo_id,
        min(session_start_ts)                                    as first_seen_ts,
        max(session_start_ts)                                    as last_seen_ts,
        date(min(session_start_ts))                              as first_seen_date,
        count(*)                                                 as session_count,
        count(distinct session_date)                             as active_days,
        sum(page_view_count)                                     as page_view_count,
        sum(engaged_seconds)                                     as engaged_seconds,
        array_agg(device_category ignore nulls
                  order by session_start_ts limit 1)[safe_offset(0)] as first_device_category,
        array_agg(country ignore nulls
                  order by session_start_ts limit 1)[safe_offset(0)] as first_country,
        countif(reached_view_item)                               as view_item_session_count,
        countif(reached_add_to_cart)                             as add_to_cart_session_count,
        countif(reached_begin_checkout)                          as checkout_session_count,
        countif(reached_purchase)                                as purchase_session_count,
        min(if(reached_purchase, session_start_ts, null))        as first_purchase_ts
    from s
    group by user_pseudo_id

),

joined as (

    select
        p.*,
        coalesce(o.order_count, 0)             as order_count,
        coalesce(o.revenue_usd, 0)             as revenue_usd,
        coalesce(o.orders_without_revenue, 0)  as orders_without_revenue
    from per_user as p
    left join orders as o using (user_pseudo_id)

)

select
    *,
    timestamp_diff(last_seen_ts, first_seen_ts, day)             as days_between_first_and_last_session,
    -- furthest stage reached across all of the visitor's sessions
    case
        when purchase_session_count > 0       then 'purchaser'
        when checkout_session_count > 0       then 'reached checkout, no purchase'
        when add_to_cart_session_count > 0    then 'added to cart, no purchase'
        when view_item_session_count > 0      then 'viewed items only'
        else 'no item views'
    end                                                          as customer_stage,
    session_count > 1                                            as is_repeat_visitor
from joined
