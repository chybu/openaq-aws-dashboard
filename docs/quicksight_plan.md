# QuickSight Dashboard Plan

The project supports an air-quality dashboard from Redshift and operations/cost dashboards from Athena and Redshift metrics views.

## Air-Quality Dashboard

Use the Redshift `mart_air_quality_daily` model. Its grain is one row per `measurement_date`, `location_id`, `sensor_id`, and `parameter_id`.

Add filters for:

- `measurement_date`
- `country_name`
- `parameter_name`

Create two map visuals:

1. A filled map using `country_name`, with `countDistinct(location_id)` or `sum(valid_reading_count)` as the value.
2. A point map using `latitude` and `longitude`, with `avg_value` for size and `parameter_name` for color.

Point-map tooltips can include:

- `location_name`
- `locality`
- `country_name`
- `sensor_name`
- `parameter_name`
- `parameter_units`
- `avg_value`
- `min_value`
- `max_value`
- `reading_count`
- `valid_reading_count`
- `invalid_reading_count`
- `last_seen_at`

Add KPI cards for active locations, valid readings, and average measurement value. Because the mart is already aggregated by sensor and day, calculate an overall average with appropriate weighting when combining rows with different `valid_reading_count` values.

Add a detail table containing location, sensor, parameter, unit, daily values, reading counts, and last-seen time.

The purpose of the maps is to highlight the selected country and show available monitoring locations. It is not to assign one unqualified air-quality average to an entire country.

## Pipeline Operations Dashboard

Use the Athena views:

- `aq_metrics.lambda_metrics_flat`
- `aq_metrics.glue_metrics_flat`

Useful visuals include run status, duration, records processed or written, dataset, function/job name, and error message. Filter by run date, service, status, and dataset.

## Billing Dashboard

Use `aq_metrics.billing_data_daily`, which keeps the latest collected row for each billing period, scope, and AWS service.

Useful visuals include total daily cost, daily cost by service, month-to-date trend, and the latest collection timestamp. Separate `cost_scope = 'total'` from `cost_scope = 'service'` to avoid double-counting totals and service groups.

## Redshift Operations

Use `analytics.redshift_query_metrics` for recent query status, elapsed time, queue time, execution time, returned rows, and query text. The view contains the last 30 days of `sys_query_history` at query time.
