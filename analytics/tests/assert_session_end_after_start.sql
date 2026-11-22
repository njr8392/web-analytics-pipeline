-- Fails (returns rows) if any session ends before it starts.
select
    session_id,
    session_start_ts,
    session_end_ts
from {{ ref('sessions') }}
where session_end_ts < session_start_ts
