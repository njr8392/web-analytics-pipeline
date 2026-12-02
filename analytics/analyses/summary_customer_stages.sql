-- Visitors by furthest stage reached, in funnel order.
select
    customer_stage,
    count(*)                                                        as visitors,
    safe_divide(count(*), sum(count(*)) over ())                    as share
from {{ ref('customers') }}
group by customer_stage
order by case customer_stage
    when 'no item views' then 1
    when 'viewed items only' then 2
    when 'added to cart, no purchase' then 3
    when 'reached checkout, no purchase' then 4
    else 5 end
