-- Purchase events vs orders vs revenue, for the whole loaded range.
select
    (select count(*) from {{ ref('int_events_sessionized') }} where event_name = 'purchase') as purchase_events,
    count(*)                                                    as orders,
    countif(purchase_events_for_order > 1)                      as orders_with_duplicate_events,
    countif(transaction_id is null)                             as orders_without_transaction_id,
    countif(coalesce(purchase_revenue_usd, 0) = 0)              as orders_without_revenue,
    sum(purchase_revenue_usd)                                   as revenue_usd,
    safe_divide(sum(purchase_revenue_usd), countif(purchase_revenue_usd > 0)) as avg_order_value_usd
from {{ ref('int_purchases') }}
