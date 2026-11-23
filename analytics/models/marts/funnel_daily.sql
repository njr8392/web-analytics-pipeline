-- Daily strict funnel, by session start date (UTC) and device category.
-- Every session appears in `sessions`; a session counts at a step only if it
-- reached all earlier steps in order (see int_session_funnel).
--
-- Counts are the source of truth. To get a multi-day rate, sum the counts
-- first and divide afterwards; do not average the daily rates.

with session_dims as (

    select
        session_id,
        session_date,
        coalesce(device_category, '(not set)') as device_category
    from {{ ref('sessions') }}

),

funnel as (

    select * from {{ ref('int_session_funnel') }}

),

counts as (

    select
        d.session_date,
        d.device_category,
        count(*)                                        as sessions,
        countif(f.view_item_ts is not null)             as viewed_item,
        countif(f.add_to_cart_ts is not null)           as added_to_cart,
        countif(f.begin_checkout_ts is not null)        as began_checkout,
        countif(f.add_shipping_info_ts is not null)     as added_shipping_info,
        countif(f.add_payment_info_ts is not null)      as added_payment_info,
        countif(f.purchase_ts is not null)              as purchased
    from session_dims as d
    left join funnel as f using (session_id)
    group by d.session_date, d.device_category

)

select
    *,
    safe_divide(added_to_cart, viewed_item)             as view_to_cart_rate,
    safe_divide(began_checkout, added_to_cart)          as cart_to_checkout_rate,
    safe_divide(added_shipping_info, began_checkout)    as checkout_to_shipping_rate,
    safe_divide(added_payment_info, added_shipping_info) as shipping_to_payment_rate,
    safe_divide(purchased, added_payment_info)          as payment_to_purchase_rate,
    safe_divide(purchased, viewed_item)                 as view_to_purchase_rate
from counts
