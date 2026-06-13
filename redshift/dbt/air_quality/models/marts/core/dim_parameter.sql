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

-- Parameter metadata rows that are new or changed since the last run.
source_parameters as (
    select
        parameter_id,
        parameter_name,
        parameter_units,
        parameter_display_name,
        parameter_group,
        processing_timestamp
    from {{ source('staging', 'stg_sensor') }}
    where parameter_id is not null

    {% if is_incremental() %}
      and processing_timestamp > (select processing_time from incremental_watermark)
    {% endif %}
),

-- Latest metadata row per parameter based on staging processing time.
latest_parameter_metadata as (
    select
        parameter_id,
        parameter_name,
        parameter_units,
        parameter_display_name,
        parameter_group,
        processing_timestamp as processing_time,
        row_number() over (
            partition by parameter_id
            order by processing_timestamp desc
        ) as row_number
    from source_parameters
)

-- Final dim_parameter row: one row per parameter_id, merged by dbt using the model unique key.
select
    parameter_id,
    parameter_name,
    parameter_units,
    parameter_display_name,
    parameter_group,
    processing_time
from latest_parameter_metadata
where row_number = 1
