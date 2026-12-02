-- Fails (returns a row) if the customers mart does not account for every session
-- and every purchasing session in the sessions mart.
select
    c.sessions_in_customers,
    s.sessions_total,
    c.purchase_sessions_in_customers,
    s.purchase_sessions_total
from (
    select sum(session_count) as sessions_in_customers,
           sum(purchase_session_count) as purchase_sessions_in_customers
    from {{ ref('customers') }}
) as c
cross join (
    select count(*) as sessions_total,
           countif(reached_purchase) as purchase_sessions_total
    from {{ ref('sessions') }}
) as s
where c.sessions_in_customers != s.sessions_total
   or c.purchase_sessions_in_customers != s.purchase_sessions_total
