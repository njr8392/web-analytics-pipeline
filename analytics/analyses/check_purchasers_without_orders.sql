-- Visitors who have a session with a purchase event but no order credited to them.
select user_pseudo_id, purchase_session_count, order_count, first_purchase_ts
from {{ ref('customers') }}
where purchase_session_count > 0 and order_count = 0
order by first_purchase_ts
