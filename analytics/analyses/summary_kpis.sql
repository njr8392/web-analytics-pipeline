-- One row of headline KPIs for the whole loaded date range (sums counts, then divides).
select
    min(session_date)                                    as first_date,
    max(session_date)                                    as last_date,
    sum(sessions)                                        as sessions,
    sum(bounced_sessions)                                as bounced_sessions,
    sum(add_to_cart_sessions)                            as add_to_cart_sessions,
    sum(checkout_sessions)                               as checkout_sessions,
    sum(purchase_sessions)                               as purchase_sessions,
    safe_divide(sum(bounced_sessions), sum(sessions))        as bounce_rate,
    safe_divide(sum(add_to_cart_sessions), sum(sessions))    as add_to_cart_rate,
    safe_divide(sum(checkout_sessions), sum(sessions))       as checkout_rate,
    safe_divide(sum(purchase_sessions), sum(sessions))       as conversion_rate
from {{ ref('kpi_daily') }}
