create or replace view analytics.redshift_query_metrics as
select
    query_id,
    user_id,
    trim(username) as username,
    trim(database_name) as database_name,
    trim(query_type) as query_type,
    trim(status) as status,
    start_time,
    end_time,
    elapsed_time / 1000000.0 as elapsed_seconds,
    queue_time / 1000000.0 as queue_seconds,
    execution_time / 1000000.0 as execution_seconds,
    returned_rows,
    returned_bytes,
    trim(query_text) as query_text
from sys_query_history
where start_time >= dateadd(day, -30, getdate());