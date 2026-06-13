CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.stg_location (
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

CREATE TABLE IF NOT EXISTS staging.stg_sensor (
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

CREATE TABLE IF NOT EXISTS staging.stg_measurement (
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
