-- One row per order, built from purchase events in int_events_sessionized.
--
-- Purchase events can be duplicated, so events are collapsed to one order per
-- transaction_id (the earliest event wins). A purchase event with no usable
-- transaction_id is treated as its own order, since there is nothing to match it on.
-- Revenue is the revenue GA4 reports on the order's first purchase event. Some orders
-- may report zero or null revenue (on Dec 1, 10 of 107 purchase events had no positive
-- revenue; whether those are zero or null is checked in analyses/check_purchase_revenue).

with purchase_events as (

    select
        session_id,
        user_pseudo_id,
        event_ts,
        purchase_revenue_usd,
        case
            when transaction_id is null or transaction_id in ('', '(not set)', '<Other>') then null
            else transaction_id
        end as transaction_id
    from {{ ref('int_events_sessionized') }}
    where event_name = 'purchase'

),

keyed as (

    select
        *,
        coalesce(
            transaction_id,
            concat('no_txn_', session_id, '_', cast(unix_micros(event_ts) as string))
        ) as order_key
    from purchase_events

),

ranked as (

    select
        *,
        row_number() over (partition by order_key order by event_ts, session_id) as rn,
        count(*) over (partition by order_key)                                   as purchase_events_for_order
    from keyed

)

select
    order_key,
    transaction_id,
    session_id,
    user_pseudo_id,
    event_ts as purchase_ts,
    purchase_revenue_usd,
    purchase_events_for_order
from ranked
where rn = 1
