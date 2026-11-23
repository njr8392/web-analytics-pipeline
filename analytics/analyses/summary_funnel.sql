-- Strict ordered funnel for the whole loaded date range, in long form (one row per step),
-- ready to chart. Counts come from funnel_daily; rates are computed after summing.
with totals as (

    select
        sum(sessions)            as sessions,
        sum(viewed_item)         as viewed_item,
        sum(added_to_cart)       as added_to_cart,
        sum(began_checkout)      as began_checkout,
        sum(added_shipping_info) as added_shipping_info,
        sum(added_payment_info)  as added_payment_info,
        sum(purchased)           as purchased
    from {{ ref('funnel_daily') }}

),

steps as (

    select 1 as step_number, 'All sessions'       as step, sessions            as step_sessions from totals
    union all select 2, 'View item',         viewed_item         from totals
    union all select 3, 'Add to cart',       added_to_cart       from totals
    union all select 4, 'Begin checkout',    began_checkout      from totals
    union all select 5, 'Add shipping info', added_shipping_info from totals
    union all select 6, 'Add payment info',  added_payment_info  from totals
    union all select 7, 'Purchase',          purchased           from totals

)

select
    step_number,
    step,
    step_sessions,
    safe_divide(step_sessions, lag(step_sessions) over (order by step_number))         as pct_of_previous_step,
    safe_divide(step_sessions, first_value(step_sessions) over (order by step_number)) as pct_of_all_sessions
from steps
order by step_number
