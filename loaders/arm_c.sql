CREATE DATABASE IF NOT EXISTS landslide;

DROP TABLE IF EXISTS landslide.events_sf${sf} SYNC;

CREATE TABLE landslide.events_sf${sf} (
    event_id Int64,
    event_ts DateTime('UTC'),
    event_date Date32,
    event_year Int16,
    event_month Int8,
    country_code Nullable(String),
    country_name Nullable(String),
    admin_division Nullable(String),
    landslide_category Nullable(String),
    landslide_trigger Nullable(String),
    landslide_size Nullable(String),
    landslide_setting Nullable(String),
    location_accuracy_km Nullable(Float32),
    fatality_count Nullable(Int32),
    injury_count Nullable(Int32),
    latitude Float64,
    longitude Float64,
    h3_r5 Int64,
    h3_r7 Int64,
    event_title Nullable(String),
    event_description Nullable(String),
    location_description Nullable(String),
    source_name Nullable(String),
    is_synthetic Bool,
    ingest_run_id String
)
ENGINE = MergeTree
PARTITION BY event_year
ORDER BY (country_code, h3_r5, event_ts)
SETTINGS allow_nullable_key = 1;

INSERT INTO landslide.events_sf${sf}
SELECT
    event_id, event_ts, event_date, event_year, event_month, country_code, country_name,
    admin_division, landslide_category, landslide_trigger, landslide_size, landslide_setting,
    location_accuracy_km, fatality_count, injury_count, latitude, longitude, h3_r5, h3_r7,
    event_title, event_description, location_description, source_name, is_synthetic,
    ingest_run_id
FROM hdfs('hdfs://namenode:8020/landslide/canonical/sf=${sf}/*.parquet', 'Parquet');
