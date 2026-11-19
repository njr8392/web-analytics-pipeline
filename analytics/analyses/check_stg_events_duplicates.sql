SELECT COUNT(*) AS duplicate_groups, SUM(n) AS rows_involved
FROM (
  SELECT user_pseudo_id, event_ts, event_name, COUNT(*) AS n
  FROM {{ref ('stg_events')}}
  GROUP BY 1, 2, 3
  HAVING n > 1
  

/* Check duplicate events 

Result
Row	duplicate_groups	rows_involved
1	0	null

*/
