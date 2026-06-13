# dbt Modeling Plan

This plan covers the dbt transformation layer built from the cleaned Redshift staging tables.

Source Redshift staging tables:

```text
staging.stg_location
staging.stg_sensor
staging.stg_measurement
```

Rules for this layer:

```text
Use UTC measurement time for last_seen_utc.
Treat stg_sensor.sensor_id as the primary key for sensors.
Create dimension tables for reusable entities.
Create fact tables for measurement events and daily aggregates.
Avoid duplicate daily fact rows by using the declared grain as the dbt unique key.
```

Recommended build order:

```text
dim_location
dim_parameter
dim_sensor
fact_measurement
fact_measurement_daily
mart_air_quality_daily
```

## dim_location

Grain:

```text
One row per location_id.
```

Source tables:

```text
staging.stg_location
staging.stg_measurement
```

Use columns from `staging.stg_location`:

```text
location_id
location_name
locality
timezone
country_id
country_code
country_name
latitude
longitude
is_valid_coordinate
is_mobile
is_monitor
provider_id
provider_name
owner_id
owner_name
processing_timestamp
```

Use columns from `staging.stg_measurement`:

```text
location_id
datetime_utc
```

Output columns:

```text
location_id
location_name
locality
timezone
country_id
country_code
country_name
latitude
longitude
is_valid_coordinate
is_mobile
is_monitor
provider_id
provider_name
owner_id
owner_name
last_seen_utc
processing_time
```

Transformed columns:

```text
last_seen_utc = max(stg_measurement.datetime_utc)
processing_time = greatest latest stg_location.processing_timestamp or stg_measurement.processing_timestamp for the location
```

Notes:

```text
Do not use stg_location.datetime_last_utc for last_seen_utc.
Use actual measurement activity from stg_measurement.datetime_utc.
```

Incremental behavior:

```text
On the first run, load all locations from staging.stg_location and measurement activity from staging.stg_measurement.
On later runs, find changed location_id values from new stg_location rows and new stg_measurement rows.
Recompute only changed location rows and merge them by location_id.
Only keep locations that have at least one non-null stg_measurement.datetime_utc.
When location_id already exists, update the existing row.
When location_id is new, insert a new row.
```

## dim_parameter

Grain:

```text
One row per parameter_id.
```

Materialization:

```text
Incremental merge.
```

Recommended dbt unique key:

```text
parameter_id
```

Source table:

```text
staging.stg_sensor
```

Use columns:

```text
parameter_id
parameter_name
parameter_units
parameter_display_name
parameter_group
processing_timestamp
```

Output columns:

```text
parameter_id
parameter_name
parameter_units
parameter_display_name
parameter_group
processing_time
```

Transformed columns:

```text
processing_time = latest stg_sensor.processing_timestamp for the parameter metadata row
```

Incremental behavior:

```text
On the first run, load all parameters from staging.stg_sensor.
On later runs, read parameter rows newer than the current max processing_time in dim_parameter.
When parameter_id already exists, update the existing row.
When parameter_id is new, insert a new row.
```

## dim_sensor

Grain:

```text
One row per sensor_id.
```

Primary key:

```text
sensor_id
```

Materialization:

```text
Incremental merge.
```

Recommended dbt unique key:

```text
sensor_id
```

Source table:

```text
staging.stg_sensor
staging.stg_measurement
```

Use columns:

```text
sensor_id
location_id
sensor_name
parameter_id
processing_timestamp
datetime_utc
```

Output columns:

```text
sensor_id
location_id
parameter_id
sensor_name
last_seen_at
processing_time
```

Transformed columns:

```text
last_seen_at = max(stg_measurement.datetime_utc)
processing_time = greatest latest stg_sensor.processing_timestamp or stg_measurement.processing_timestamp for the sensor
```

Incremental behavior:

```text
On the first run, load all sensors from staging.stg_sensor and measurement activity from staging.stg_measurement.
On later runs, find changed sensor_id values from new stg_sensor rows and new stg_measurement rows.
Recompute only changed sensor rows and merge them by sensor_id.
Only keep sensors that have at least one non-null stg_measurement.datetime_utc.
When sensor_id already exists, update the existing row.
When sensor_id is new, insert a new row.
```

## fact_measurement

Grain:

```text
One row per sensor_id + datetime_utc.
```

Recommended dbt unique key:

```text
sensor_id + datetime_utc
```

Source tables:

```text
staging.stg_measurement
dim_sensor
```

Use columns from `staging.stg_measurement`:

```text
location_id
sensor_id
datetime_utc
datetime_local
measurement_date
measurement_hour
year
month
day
hour
value_clean
is_valid_measurement
invalid_reason
latitude
longitude
is_valid_coordinate
processing_timestamp
```

Use columns from `dim_sensor`:

```text
parameter_id
```

Output columns:

```text
sensor_id
location_id
parameter_id
datetime_utc
datetime_local
measurement_date
measurement_hour
year
month
day
hour
value
is_valid_measurement
invalid_reason
latitude
longitude
is_valid_coordinate
processing_timestamp
```

Transformed columns:

```text
parameter_id = dim_sensor.parameter_id
value = value_clean
```

Incremental behavior:

```text
On the first run, load all measurements from staging.stg_measurement that have sensor_id and datetime_utc.
On later runs, read measurement rows newer than the current max processing_timestamp in fact_measurement.
Deduplicate incoming rows to one row per sensor_id + datetime_utc using latest processing_timestamp.
When sensor_id + datetime_utc already exists, update the existing row.
When sensor_id + datetime_utc is new, insert a new row.
```

## fact_measurement_daily

Grain:

```text
One row per measurement_date + location_id + sensor_id + parameter_id.
```

Recommended dbt unique key:

```text
measurement_date + location_id + sensor_id + parameter_id
```

Source table:

```text
fact_measurement
```

Use columns:

```text
measurement_date
location_id
sensor_id
parameter_id
value
is_valid_measurement
invalid_reason
processing_timestamp
```

Output columns:

```text
measurement_date
location_id
sensor_id
parameter_id
reading_count
valid_reading_count
invalid_reading_count
avg_value
min_value
max_value
last_seen_at
processing_time
```

Transformed columns:

```text
reading_count = count(*)
valid_reading_count = count where is_valid_measurement = true
invalid_reading_count = count where is_valid_measurement = false
avg_value = avg(value) where is_valid_measurement = true
min_value = min(value) where is_valid_measurement = true
max_value = max(value) where is_valid_measurement = true
last_seen_at = max(datetime_utc)
processing_time = max(processing_timestamp)
```

Incremental behavior:

```text
On the first run, aggregate all fact_measurement rows.
On later runs, find measurement_date values with fact_measurement rows newer than the current max processing_time.
Recompute complete daily groups for affected dates and merge them by measurement_date + location_id + sensor_id + parameter_id.
When the same day is processed again, dbt updates existing daily rows instead of inserting duplicates.
```

## mart_air_quality_daily

Grain:

```text
One row per measurement_date + location_id + sensor_id + parameter_id.
```

Source tables:

```text
fact_measurement_daily
dim_location
dim_sensor
dim_parameter
```

Use columns from `fact_measurement_daily`:

```text
measurement_date
location_id
sensor_id
parameter_id
reading_count
valid_reading_count
invalid_reading_count
avg_value
min_value
max_value
last_seen_at
processing_time
```

Use columns from `dim_location`:

```text
location_name
locality
timezone
country_code
country_name
latitude
longitude
provider_name
owner_name
```

Use columns from `dim_sensor`:

```text
sensor_name
```

Use columns from `dim_parameter`:

```text
parameter_name
parameter_units
parameter_group
```

Output columns:

```text
measurement_date
country_code
country_name
locality
location_id
location_name
timezone
latitude
longitude
provider_name
owner_name
sensor_id
sensor_name
parameter_id
parameter_name
parameter_units
parameter_group
reading_count
valid_reading_count
invalid_reading_count
avg_value
min_value
max_value
last_seen_at
processing_time
```

Transformed columns:

```text
No new metric transformation.
This model joins facts and dimensions into a dashboard-ready daily table.
```
