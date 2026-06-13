# Staging Cleaning Plan

This plan covers the first Redshift staging layer for the AWS dashboard project.

Source Iceberg tables backed by S3 and registered in the Glue Data Catalog:

```text
location
sensor
measurement
```

Target Redshift staging tables:

```text
stg_location
stg_sensor
stg_measurement
```

Rules for this stage:

```text
Clean fields only.
Preserve all source rows.
Do not deduplicate.
Do not create primary keys or foreign keys.
Do not infer country-specific rules.
Do not remap timezone values.
```

## Incremental Loading

The Glue job reads a per-table watermark from the S3 path supplied by `REDSHIFT_WATERMARK_S3_PATH`. It filters each Iceberg DataFrame to rows whose `processing_timestamp` is newer than the stored watermark.

After a successful non-empty Redshift write, the job stores the maximum processed timestamp back in the watermark JSON object. It also writes per-dataset success or failure metrics to `METRICS_S3_PATH`.

The Redshift connector uses `REDSHIFT_TMP_DIR` as temporary S3 storage while loading through the configured Glue JDBC connection.

## stg_location

Cleaning strategy:

| Area | Rule |
|---|---|
| IDs | Cast `location_id`, `country_id`, `provider_id`, and `owner_id` to `BIGINT`. |
| Text | Trim string columns. |
| Empty values | Convert `""`, `"N/A"`, `"null"`, and `"(empty value)"` to SQL `NULL`. |
| Timezone | Keep source timezone value unchanged after trim/null cleanup. |
| Country | Keep source country values unchanged after trim/null cleanup. |
| Coordinates | Cast `latitude` and `longitude` to `DOUBLE PRECISION`. |
| Coordinate validity | Add `is_valid_coordinate` using only the global coordinate range. |
| Booleans | Cast `is_mobile` and `is_monitor` to `BOOLEAN`. |
| Datetimes | Parse UTC datetimes as UTC timestamps. Parse local datetimes as local wall-clock timestamps by removing the timezone suffix before parsing. |
| Rows | Preserve all rows. No dedupe. |

Schema:

```sql
CREATE TABLE stg_location (
    location_id BIGINT,
    location_name VARCHAR(500),
    locality VARCHAR(500),
    timezone VARCHAR(100),

    country_id BIGINT,
    country_code VARCHAR(10),
    country_name VARCHAR(200),

    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    is_valid_coordinate BOOLEAN,

    is_mobile BOOLEAN,
    is_monitor BOOLEAN,

    provider_id BIGINT,
    provider_name VARCHAR(300),

    owner_id BIGINT,
    owner_name VARCHAR(300),

    datetime_first_utc TIMESTAMP,
    datetime_first_local TIMESTAMP,
    datetime_last_utc TIMESTAMP,
    datetime_last_local TIMESTAMP,

    processing_timestamp TIMESTAMP
);
```

## stg_sensor

Cleaning strategy:

| Area | Rule |
|---|---|
| IDs | Cast `location_id`, `sensor_id`, and `parameter_id` to `BIGINT`. |
| Text | Trim string columns. |
| Empty values | Convert `""`, `"N/A"`, `"null"`, and `"(empty value)"` to SQL `NULL`. |
| Parameter name | Lowercase `parameter_name`. |
| Units | Keep source `parameter_units` unchanged after trim/null cleanup. |
| Display name | Keep source `parameter_display_name` unchanged after trim/null cleanup. |
| Parameter group | Derive `parameter_group` from `parameter_name`. |
| Rows | Preserve all rows. No dedupe. |

Parameter group mapping:

```text
pm25, pm10 -> particulate
co, no2, o3, so2 -> gas
temperature, humidity, relativehumidity, pressure -> weather
everything else -> other
```

Schema:

```sql
CREATE TABLE stg_sensor (
    location_id BIGINT,
    sensor_id BIGINT,

    sensor_name VARCHAR(300),

    parameter_id BIGINT,
    parameter_name VARCHAR(100),
    parameter_units VARCHAR(100),
    parameter_display_name VARCHAR(200),
    parameter_group VARCHAR(100),

    processing_timestamp TIMESTAMP
);
```

## stg_measurement

Cleaning strategy:

| Area | Rule |
|---|---|
| IDs | Cast `location_id` and `sensor_id` to `BIGINT`. |
| Datetimes | Parse `datetime_utc` as a UTC timestamp. Parse `datetime_local` as a local wall-clock timestamp by removing the timezone suffix before parsing. |
| Time columns | Derive `measurement_date`, `measurement_hour`, `year`, `month`, `day`, and `hour` from `datetime_utc`. |
| Value | Cast source `value` to `DOUBLE PRECISION` as `value_raw`. |
| Clean value | Create `value_clean`; set it to `NULL` when source value is `-999`, otherwise keep the numeric value. |
| Measurement validity | Add `is_valid_measurement`. It is `false` when `datetime_utc` is null, value is null, value is `-999`, or value is negative. |
| Invalid reason | Add `invalid_reason` for invalid rows. |
| Coordinates | Cast `latitude` and `longitude` to `DOUBLE PRECISION`. |
| Coordinate validity | Add `is_valid_coordinate` using only the global coordinate range. |
| Rows | Preserve all rows. No dedupe. |

Invalid reason values:

```text
missing_datetime
null_value
sentinel_negative_999
negative_value
```

Schema:

```sql
CREATE TABLE stg_measurement (
    location_id BIGINT,
    sensor_id BIGINT,

    datetime_utc TIMESTAMP,
    datetime_local TIMESTAMP,

    measurement_date DATE,
    measurement_hour TIMESTAMP,
    year SMALLINT,
    month SMALLINT,
    day SMALLINT,
    hour SMALLINT,

    value_raw DOUBLE PRECISION,
    value_clean DOUBLE PRECISION,
    is_valid_measurement BOOLEAN,
    invalid_reason VARCHAR(300),

    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    is_valid_coordinate BOOLEAN,

    processing_timestamp TIMESTAMP
);
```
