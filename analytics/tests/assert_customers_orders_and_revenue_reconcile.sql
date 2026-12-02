-- Fails (returns a row) if customers does not carry every order and every dollar of
-- revenue in int_purchases. Revenue is compared to the cent to allow float rounding.
select
    c.orders_in_customers, p.orders_total,
    c.revenue_in_customers, p.revenue_total
from (
    select sum(order_count) as orders_in_customers, sum(revenue_usd) as revenue_in_customers
    from {{ ref('customers') }}
) as c
cross join (
    select count(*) as orders_total, coalesce(sum(purchase_revenue_usd), 0) as revenue_total
    from {{ ref('int_purchases') }}
) as p
where c.orders_in_customers != p.orders_total
   or abs(c.revenue_in_customers - p.revenue_total) > 0.01
