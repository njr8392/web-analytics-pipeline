-- One row per session that viewed an item, with the timestamp at which each
-- later funnel step was reached IN ORDER.
--
-- Strict rule: a step counts only if it happened at or after the previous
-- counted step. Example: an add_to_cart that happened before the first
-- view_item does not count; the session needs an add_to_cart at or after it.
--
-- Choices to document:
--   * Sessions with no view_item are excluded (the funnel starts at view_item).
--   * Events with identical timestamps are allowed to satisfy the next step
--     (>=, not >), because their true order is unknown.

with funnel_events as (

    select
        session_id,
        event_name,
        event_ts
    from {{ ref('int_events_sessionized') }}
    where event_name in (
        'view_item',
        'add_to_cart',
        'begin_checkout',
        'add_shipping_info',
        'add_payment_info',
        'purchase'
    )

),

step_1 as (

    select
        session_id,
        min(event_ts) as view_item_ts
    from funnel_events
    where event_name = 'view_item'
    group by session_id

),

step_2 as (

    select
        p.session_id,
        min(e.event_ts) as add_to_cart_ts
    from step_1 as p
    join funnel_events as e
        on e.session_id = p.session_id
        and e.event_name = 'add_to_cart'
        and e.event_ts >= p.view_item_ts
    group by p.session_id

),

step_3 as (

    select
        p.session_id,
        min(e.event_ts) as begin_checkout_ts
    from step_2 as p
    join funnel_events as e
        on e.session_id = p.session_id
        and e.event_name = 'begin_checkout'
        and e.event_ts >= p.add_to_cart_ts
    group by p.session_id

),

step_4 as (

    select
        p.session_id,
        min(e.event_ts) as add_shipping_info_ts
    from step_3 as p
    join funnel_events as e
        on e.session_id = p.session_id
        and e.event_name = 'add_shipping_info'
        and e.event_ts >= p.begin_checkout_ts
    group by p.session_id

),

step_5 as (

    select
        p.session_id,
        min(e.event_ts) as add_payment_info_ts
    from step_4 as p
    join funnel_events as e
        on e.session_id = p.session_id
        and e.event_name = 'add_payment_info'
        and e.event_ts >= p.add_shipping_info_ts
    group by p.session_id

),

step_6 as (

    select
        p.session_id,
        min(e.event_ts) as purchase_ts
    from step_5 as p
    join funnel_events as e
        on e.session_id = p.session_id
        and e.event_name = 'purchase'
        and e.event_ts >= p.add_payment_info_ts
    group by p.session_id

)

select
    session_id,
    view_item_ts,
    add_to_cart_ts,
    begin_checkout_ts,
    add_shipping_info_ts,
    add_payment_info_ts,
    purchase_ts
from step_1
left join step_2 using (session_id)
left join step_3 using (session_id)
left join step_4 using (session_id)
left join step_5 using (session_id)
left join step_6 using (session_id)
