-- Current target watermark used to find source rows that arrived since the last run.
with incremental_watermark as (
    select
        {% if is_incremental() %}
            coalesce(max(processing_time), '1900-01-01'::timestamp) as processing_time
        from {{ this }}
        {% else %}
            '1900-01-01'::timestamp as processing_time
        {% endif %}
),

-- Sensors affected by new metadata rows or new measurement rows.
changed_sensors as (
    select distinct sensor_id
    from {{ source('staging', 'stg_sensor') }}
    where sensor_id is not null

    {% if is_incremental() %}
      and processing_timestamp > (select processing_time from incremental_watermark)
    {% endif %}

    union

    select distinct sensor_id
    from {{ source('staging', 'stg_measurement') }}
    where sensor_id is not null

    {% if is_incremental() %}
      and processing_timestamp > (select processing_time from incremental_watermark)
    {% endif %}
),

-- All sensor metadata rows for affected sensors, used to choose the current metadata.
source_sensors as (
    select
        sensor.sensor_id,
        sensor.location_id,
        sensor.parameter_id,
        sensor.sensor_name,
        sensor.processing_timestamp
    from {{ source('staging', 'stg_sensor') }} as sensor
    inner join changed_sensors
        on sensor.sensor_id = changed_sensors.sensor_id
),

-- Latest metadata row per sensor based on staging processing time.
latest_sensor_metadata as (
    select
        sensor_id,
        location_id,
        parameter_id,
        sensor_name,
        processing_timestamp as sensor_processing_time,
        row_number() over (
            partition by sensor_id
            order by processing_timestamp desc
        ) as row_number
    from source_sensors
),

-- Latest actual measurement timestamp observed for each affected sensor.
sensor_seen as (
    select
        measurement.sensor_id,
        max(measurement.datetime_utc) as last_seen_at
    from {{ source('staging', 'stg_measurement') }} as measurement
    inner join changed_sensors
        on measurement.sensor_id = changed_sensors.sensor_id
    where measurement.sensor_id is not null
      and measurement.datetime_utc is not null
    group by measurement.sensor_id
),

-- Latest measurement load timestamp for each affected sensor.
sensor_measurement_processing as (
    select
        measurement.sensor_id,
        max(measurement.processing_timestamp) as measurement_processing_time
    from {{ source('staging', 'stg_measurement') }} as measurement
    inner join changed_sensors
        on measurement.sensor_id = changed_sensors.sensor_id
    where measurement.sensor_id is not null
    group by measurement.sensor_id
)

-- Final dim_sensor row: one row per observed sensor_id, merged by dbt using the model unique key.
select
    latest_sensor_metadata.sensor_id,
    latest_sensor_metadata.location_id,
    latest_sensor_metadata.parameter_id,
    latest_sensor_metadata.sensor_name,
    sensor_seen.last_seen_at,
    greatest(
        coalesce(latest_sensor_metadata.sensor_processing_time, '1900-01-01'::timestamp),
        coalesce(sensor_measurement_processing.measurement_processing_time, '1900-01-01'::timestamp)
    ) as processing_time
from latest_sensor_metadata
inner join sensor_seen
    on latest_sensor_metadata.sensor_id = sensor_seen.sensor_id
left join sensor_measurement_processing
    on latest_sensor_metadata.sensor_id = sensor_measurement_processing.sensor_id
where latest_sensor_metadata.row_number = 1
