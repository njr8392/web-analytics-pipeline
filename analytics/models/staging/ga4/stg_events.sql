{{ config(materialized='view') }}

with source as (

    select *
    from {{ source('ga4', 'events') }}
    where _table_suffix between '{{ var("start_date", "20201201") }}'
                            and '{{ var("end_date", "20201231") }}'

)

select
    user_pseudo_id,
    timestamp_micros(event_timestamp) as event_ts,
    parse_date('%Y%m%d', event_date) as event_date,
    event_name,

    (select value.int_value from unnest(event_params)
      where key = 'ga_session_id') as ga_session_id,
    (select value.string_value from unnest(event_params)
      where key = 'page_location') as page_location,
    (select value.int_value from unnest(event_params)
      where key = 'engagement_time_msec') as engagement_time_msec,

    device.category as device_category,
    geo.country as country,
    traffic_source.source as traffic_source,
    traffic_source.medium as traffic_medium,

    ecommerce.transaction_id as transaction_id,
    ecommerce.purchase_revenue_in_usd as purchase_revenue_usd,
from source
