-- Headline customer numbers for the loaded date range.
select
    count(*)                                                        as visitors,
    countif(is_repeat_visitor)                                      as repeat_visitors,
    safe_divide(countif(is_repeat_visitor), count(*))               as repeat_visitor_share,
    avg(session_count)                                              as avg_sessions_per_visitor,
    countif(customer_stage = 'purchaser')                           as purchasers,
    safe_divide(countif(customer_stage = 'purchaser'), count(*))    as purchaser_share,
    countif(order_count > 1)                                        as repeat_purchasers,
    sum(order_count)                                                as orders,
    sum(revenue_usd)                                                as revenue_usd,
    safe_divide(sum(revenue_usd), countif(order_count > 0))         as revenue_per_purchaser_usd
from {{ ref('customers') }}
