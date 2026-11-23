-- One row per day (all devices combined) with each headline KPI, its change from
-- the previous day, and a flag for days that look unusual.
--
-- How a day gets flagged: for each metric, compare the day to the mean and standard
-- deviation of the PREVIOUS 7 days (the current day is excluded from its own baseline).
--     z = (value - mean_prev_7_days) / stddev_prev_7_days
-- A day is flagged when |z| >= the `anomaly_z` variable (default 3.5).
--
-- Notes:
--   * The first 7 days have no full baseline, so their z-scores and flags are null / false.
--   * 3.5 is a tunable heuristic, not a statistical guarantee. A 7-day baseline gives a
--     noisy standard deviation: in a simulation on pure random noise, a cutoff of 2.5
--     flagged ~6% of days (about 7 false flags a month across 5 metrics), 3.0 about 3%,
--     3.5 about 1.7% (about 2 a month) and 4.0 about 1%. Real data has weekly patterns,
--     so expect somewhat more. Also expect real flags around holidays (late December
--     traffic drops are normal, not errors). Lower the cutoff with --vars '{anomaly_z: 3}'.
--   * "Previous day" means the previous row, so a missing calendar date would be skipped.
--   * Rates are recomputed from summed counts (never an average of device-level rates).
--   * dod_pct is a relative change: (today - yesterday) / yesterday.

{% set metrics = ['sessions', 'bounce_rate', 'add_to_cart_rate', 'checkout_rate', 'conversion_rate'] %}
{% set z_threshold = var('anomaly_z', 3.5) %}

with daily as (

    select
        session_date,
        sum(sessions)                                                    as sessions,
        sum(bounced_sessions)                                            as bounced_sessions,
        sum(add_to_cart_sessions)                                        as add_to_cart_sessions,
        sum(checkout_sessions)                                           as checkout_sessions,
        sum(purchase_sessions)                                           as purchase_sessions,
        safe_divide(sum(bounced_sessions), sum(sessions))                as bounce_rate,
        safe_divide(sum(add_to_cart_sessions), sum(sessions))            as add_to_cart_rate,
        safe_divide(sum(checkout_sessions), sum(sessions))               as checkout_rate,
        safe_divide(sum(purchase_sessions), sum(sessions))               as conversion_rate
    from {{ ref('kpi_daily') }}
    group by session_date

),

baseline as (

    select
        *,
        {% for m in metrics %}
        lag({{ m }}) over (order by session_date)  as {{ m }}_prev_day,
        count({{ m }}) over prev_7                 as {{ m }}_baseline_days,
        avg({{ m }}) over prev_7                   as {{ m }}_baseline_mean,
        stddev_samp({{ m }}) over prev_7           as {{ m }}_baseline_stddev
        {%- if not loop.last %},{% endif %}
        {% endfor %}
    from daily
    window prev_7 as (order by session_date rows between 7 preceding and 1 preceding)

),

scored as (

    select
        session_date,
        bounced_sessions,
        add_to_cart_sessions,
        checkout_sessions,
        purchase_sessions,
        {% for m in metrics %}
        {{ m }},
        {{ m }}_prev_day,
        safe_divide({{ m }} - {{ m }}_prev_day, {{ m }}_prev_day)  as {{ m }}_dod_pct,
        case
            when {{ m }}_baseline_days = 7
            then safe_divide({{ m }} - {{ m }}_baseline_mean, {{ m }}_baseline_stddev)
        end                                                         as {{ m }}_z
        {%- if not loop.last %},{% endif %}
        {% endfor %}
    from baseline

)

select
    scored.*,
    {% for m in metrics %}
    coalesce(abs({{ m }}_z) >= {{ z_threshold }}, false)  as {{ m }}_flagged,
    {% endfor %}
    (
        {% for m in metrics %}
        cast(coalesce(abs({{ m }}_z) >= {{ z_threshold }}, false) as int64)
        {%- if not loop.last %} +{% endif %}
        {% endfor %}
    )                                                      as flagged_metric_count
from scored
