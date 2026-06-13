create or replace view aq_metrics.glue_metrics_flat as
select
    metric_service,
    coalesce(glue_job_name, job_name) as glue_job_name,
    coalesce(dataset_name, dataset) as dataset_name,
    job_run_id,
    status,

    raw_s3_path,
    source_table,
    target_table,

    redshift_database,
    redshift_schema,
    try_cast(redshift_watermark as timestamp) as redshift_watermark,

    coalesce(records_read, source_records_read) as source_records_read,
    records_after_watermark,
    records_written,

    try_cast(started_at as timestamp) as started_at,
    try_cast(finished_at as timestamp) as finished_at,
    duration_seconds,
    error_message,
    run_date
from aq_metrics.glue_metrics;