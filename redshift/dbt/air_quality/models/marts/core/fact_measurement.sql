-- Current target watermark used to find measurement rows that arrived since the last run.
with incremental_watermark as (
    select
        {% if is_incremental() %}
            coalesce(max(processing_timestamp), '1900-01-01'::timestamp) as processing_timestamp
        from {{ this }}
        {% else %}
            '1900-01-01'::timestamp as processing_timestamp
        {% endif %}
),

-- Measurement rows that are new or changed since the last run.
source_measurements as (
    select
        location_id,
        sensor_id,
        datetime_utc,
        datetime_local,
        measurement_date,
        measurement_hour,
        year,
        month,
        day,
        hour,
        value_clean as value,
        is_valid_measurement,
        invalid_reason,
        latitude,
        longitude,
        is_valid_coordinate,
        processing_timestamp
    from {{ source('staging', 'stg_measurement') }}
    where sensor_id is not null
      and datetime_utc is not null

    {% if is_incremental() %}
      and processing_timestamp > (select processing_timestamp from incremental_watermark)
    {% endif %}
),

-- Keep the latest loaded row for each measurement grain.
deduped_measurements as (
    select
        *,
        row_number() over (
            partition by sensor_id, datetime_utc
            order by processing_timestamp desc
        ) as row_number
    from source_measurements
)

-- Final fact row: one row per sensor_id + datetime_utc, merged by dbt using the model unique key.
select
    deduped_measurements.sensor_id,
    deduped_measurements.location_id,
    dim_sensor.parameter_id,
    deduped_measurements.datetime_utc,
    deduped_measurements.datetime_local,
    deduped_measurements.measurement_date,
    deduped_measurements.measurement_hour,
    deduped_measurements.year,
    deduped_measurements.month,
    deduped_measurements.day,
    deduped_measurements.hour,
    deduped_measurements.value,
    deduped_measurements.is_valid_measurement,
    deduped_measurements.invalid_reason,
    deduped_measurements.latitude,
    deduped_measurements.longitude,
    deduped_measurements.is_valid_coordinate,
    deduped_measurements.processing_timestamp
from deduped_measurements
inner join {{ ref('dim_sensor') }} as dim_sensor
    on deduped_measurements.sensor_id = dim_sensor.sensor_id
where deduped_measurements.row_number = 1
