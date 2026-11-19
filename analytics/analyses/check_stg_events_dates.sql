SELECT MIN(event_ts) AS first_event, MAX(event_ts) AS last_event
FROM  {{ ref( 'stg_events')}}

/* Check date range

Result
Row	first_event	last_event
1	2020-12-01 00:00:00.730722 UTC	2020-12-31 23:59:23.197109 UTC
