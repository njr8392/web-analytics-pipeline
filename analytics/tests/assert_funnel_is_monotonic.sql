-- Fails (returns rows) if any funnel step has more sessions than the step before it.
select *
from {{ ref('funnel_daily') }}
where viewed_item > sessions
   or added_to_cart > viewed_item
   or began_checkout > added_to_cart
   or added_shipping_info > began_checkout
   or added_payment_info > added_shipping_info
   or purchased > added_payment_info
