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

-- Locations affected by new metadata rows or new measurement rows.
changed_locations as (
    select distinct location_id
    from {{ source('staging', 'stg_location') }}
    where location_id is not null

    {% if is_incremental() %}
      and processing_timestamp > (select processing_time from incremental_watermark)
    {% endif %}

    union

    select distinct location_id
    from {{ source('staging', 'stg_measurement') }}
    where location_id is not null

    {% if is_incremental() %}
      and processing_timestamp > (select processing_time from incremental_watermark)
    {% endif %}
),

-- All location metadata rows for affected locations, used to choose the current metadata.
source_locations as (
    select
        location.location_id,
        location.location_name,
        location.locality,
        location.timezone,
        location.country_id,
        location.country_code,
        location.country_name,
        location.latitude,
        location.longitude,
        location.is_valid_coordinate,
        location.is_mobile,
        location.is_monitor,
        location.provider_id,
        location.provider_name,
        location.owner_id,
        location.owner_name,
        location.processing_timestamp
    from {{ source('staging', 'stg_location') }} as location
    inner join changed_locations
        on location.location_id = changed_locations.location_id
),

-- Latest metadata row per location based on staging processing time.
latest_location_metadata as (
    select
        location_id,
        location_name,
        locality,
        timezone,
        country_id,
        country_code,
        country_name,
        latitude,
        longitude,
        is_valid_coordinate,
        is_mobile,
        is_monitor,
        provider_id,
        provider_name,
        owner_id,
        owner_name,
        processing_timestamp as location_processing_time,
        row_number() over (
            partition by location_id
            order by processing_timestamp desc
        ) as row_number
    from source_locations
),

-- Latest actual measurement timestamp observed for each affected location.
location_seen as (
    select
        measurement.location_id,
        max(measurement.datetime_utc) as last_seen_utc
    from {{ source('staging', 'stg_measurement') }} as measurement
    inner join changed_locations
        on measurement.location_id = changed_locations.location_id
    where measurement.location_id is not null
      and measurement.datetime_utc is not null
    group by measurement.location_id
),

-- Latest measurement load timestamp for each affected location.
location_measurement_processing as (
    select
        measurement.location_id,
        max(measurement.processing_timestamp) as measurement_processing_time
    from {{ source('staging', 'stg_measurement') }} as measurement
    inner join changed_locations
        on measurement.location_id = changed_locations.location_id
    where measurement.location_id is not null
    group by measurement.location_id
)

-- Final dim_location row: one row per observed location_id, merged by dbt using the model unique key.
select
    latest_location_metadata.location_id,
    latest_location_metadata.location_name,
    latest_location_metadata.locality,
    latest_location_metadata.timezone,
    latest_location_metadata.country_id,
    latest_location_metadata.country_code,
    latest_location_metadata.country_name,
    latest_location_metadata.latitude,
    latest_location_metadata.longitude,
    latest_location_metadata.is_valid_coordinate,
    latest_location_metadata.is_mobile,
    latest_location_metadata.is_monitor,
    latest_location_metadata.provider_id,
    latest_location_metadata.provider_name,
    latest_location_metadata.owner_id,
    latest_location_metadata.owner_name,
    location_seen.last_seen_utc,
    greatest(
        coalesce(latest_location_metadata.location_processing_time, '1900-01-01'::timestamp),
        coalesce(location_measurement_processing.measurement_processing_time, '1900-01-01'::timestamp)
    ) as processing_time
from latest_location_metadata
inner join location_seen
    on latest_location_metadata.location_id = location_seen.location_id
left join location_measurement_processing
    on latest_location_metadata.location_id = location_measurement_processing.location_id
where latest_location_metadata.row_number = 1
