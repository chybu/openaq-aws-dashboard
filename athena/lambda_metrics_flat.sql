create or replace view aq_metrics.lambda_metrics_flat as
select
    metric_service,
    coalesce(lambda_function_name, function_name) as lambda_function_name,
    request_id,
    status,
    records_processed,
    records_by_dataset.locations as location_records,
    records_by_dataset.sensors as sensor_records,
    records_by_dataset.measurements as measurement_records,
    s3_locations.locations as location_s3_path,
    s3_locations.sensors as sensor_s3_path,
    s3_locations.measurements as measurement_s3_path,
    cast(from_iso8601_timestamp(started_at) as timestamp) as started_at,
    cast(from_iso8601_timestamp(finished_at) as timestamp) as finished_at,
    duration_seconds,
    error_message,
    run_date
from aq_metrics.lambda_metrics;