-- How many orders report zero or null revenue, and how many orders share a session.
select
    count(*)                                         as orders,
    countif(purchase_revenue_usd is null)            as null_revenue_orders,
    countif(purchase_revenue_usd = 0)                as zero_revenue_orders,
    count(distinct session_id)                       as sessions_with_orders,
    count(*) - count(distinct session_id)            as extra_orders_in_shared_sessions,
    countif(transaction_id is null)                  as orders_without_transaction_id,
    countif(transaction_id is null and coalesce(purchase_revenue_usd, 0) = 0) as no_txn_and_zero_revenue
from {{ ref('int_purchases') }}
