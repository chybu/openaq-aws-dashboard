-- Current target watermark used to find daily fact rows that changed since the last run.
with incremental_watermark as (
    select
        {% if is_incremental() %}
            coalesce(max(processing_time), '1900-01-01'::timestamp) as processing_time
        from {{ this }}
        {% else %}
            '1900-01-01'::timestamp as processing_time
        {% endif %}
),

-- Daily fact rows that are new or changed since the last mart run.
changed_daily as (
    select *
    from {{ ref('fact_measurement_daily') }}
    where 1 = 1

    {% if is_incremental() %}
      and processing_time > (select processing_time from incremental_watermark)
    {% endif %}
)

-- Dashboard-ready daily air-quality table with facts joined to location, sensor, and parameter dimensions.
select
    daily.measurement_date,
    location.country_code,
    location.country_name,
    location.locality,
    daily.location_id,
    location.location_name,
    location.timezone,
    location.latitude,
    location.longitude,
    location.provider_name,
    location.owner_name,
    daily.sensor_id,
    sensor.sensor_name,
    daily.parameter_id,
    parameter.parameter_name,
    parameter.parameter_units,
    parameter.parameter_group,
    daily.reading_count,
    daily.valid_reading_count,
    daily.invalid_reading_count,
    daily.avg_value,
    daily.min_value,
    daily.max_value,
    daily.last_seen_at,
    daily.processing_time
from changed_daily as daily
inner join {{ ref('dim_location') }} as location
    on daily.location_id = location.location_id
inner join {{ ref('dim_sensor') }} as sensor
    on daily.sensor_id = sensor.sensor_id
inner join {{ ref('dim_parameter') }} as parameter
    on daily.parameter_id = parameter.parameter_id
