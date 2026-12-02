-- Fails (returns rows) if first_purchase_ts is set for a visitor with no purchase
-- sessions, or missing for one with purchase sessions.
select user_pseudo_id, purchase_session_count, first_purchase_ts
from {{ ref('customers') }}
where (purchase_session_count > 0) != (first_purchase_ts is not null)
