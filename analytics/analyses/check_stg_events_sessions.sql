SELECT
  COUNT(*) AS total_events,
  COUNTIF(ga_session_id IS NULL) AS events_missing_session_id,
  COUNT(DISTINCT CONCAT(user_pseudo_id, '-', CAST(ga_session_id AS STRING))) AS ga4_sessions
FROM {{ref ('stg_events')}}



/* Check number of sessions

Result
Row	total_events	events_missing_session_id	ga4_sessions
1	1612725	0	133368

*/


