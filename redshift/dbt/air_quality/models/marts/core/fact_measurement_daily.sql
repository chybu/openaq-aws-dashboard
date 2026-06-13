-- Current target watermark used to find fact rows that changed since the last run.
with incremental_watermark as (
    select
        {% if is_incremental() %}
            coalesce(max(processing_time), '1900-01-01'::timestamp) as processing_time
        from {{ this }}
        {% else %}
            '1900-01-01'::timestamp as processing_time
        {% endif %}
),

-- Dates affected by newly loaded or changed measurement facts.
changed_dates as (
    select distinct measurement_date
    from {{ ref('fact_measurement') }}
    where measurement_date is not null

    {% if is_incremental() %}
      and processing_timestamp > (select processing_time from incremental_watermark)
    {% endif %}
),

-- Recompute complete daily groups for affected dates.
source_measurements as (
    select
        fact_measurement.measurement_date,
        fact_measurement.location_id,
        fact_measurement.sensor_id,
        fact_measurement.parameter_id,
        fact_measurement.datetime_utc,
        fact_measurement.value,
        fact_measurement.is_valid_measurement,
        fact_measurement.processing_timestamp
    from {{ ref('fact_measurement') }} as fact_measurement
    inner join changed_dates
        on fact_measurement.measurement_date = changed_dates.measurement_date
)

-- Final daily fact row: one row per date + location + sensor + parameter.
select
    measurement_date,
    location_id,
    sensor_id,
    parameter_id,
    count(*) as reading_count,
    sum(case when is_valid_measurement = true then 1 else 0 end) as valid_reading_count,
    sum(case when is_valid_measurement = false then 1 else 0 end) as invalid_reading_count,
    avg(case when is_valid_measurement = true then value end) as avg_value,
    min(case when is_valid_measurement = true then value end) as min_value,
    max(case when is_valid_measurement = true then value end) as max_value,
    max(datetime_utc) as last_seen_at,
    max(processing_timestamp) as processing_time
from source_measurements
group by
    measurement_date,
    location_id,
    sensor_id,
    parameter_id
