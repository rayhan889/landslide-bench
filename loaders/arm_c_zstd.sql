CREATE DATABASE IF NOT EXISTS landslide;

DROP TABLE IF EXISTS landslide.events_zstd_sf${sf} SYNC;

CREATE TABLE landslide.events_zstd_sf${sf} (
    event_id Int64 CODEC(ZSTD(3)),
    event_ts DateTime('UTC') CODEC(ZSTD(3)),
    event_date Date32 CODEC(ZSTD(3)),
    event_year Int16 CODEC(ZSTD(3)),
    event_month Int8 CODEC(ZSTD(3)),
    country_code Nullable(String) CODEC(ZSTD(3)),
    country_name Nullable(String) CODEC(ZSTD(3)),
    admin_division Nullable(String) CODEC(ZSTD(3)),
    landslide_category Nullable(String) CODEC(ZSTD(3)),
    landslide_trigger Nullable(String) CODEC(ZSTD(3)),
    landslide_size Nullable(String) CODEC(ZSTD(3)),
    landslide_setting Nullable(String) CODEC(ZSTD(3)),
    location_accuracy_km Nullable(Float32) CODEC(ZSTD(3)),
    fatality_count Nullable(Int32) CODEC(ZSTD(3)),
    injury_count Nullable(Int32) CODEC(ZSTD(3)),
    latitude Float64 CODEC(ZSTD(3)),
    longitude Float64 CODEC(ZSTD(3)),
    h3_r5 Int64 CODEC(ZSTD(3)),
    h3_r7 Int64 CODEC(ZSTD(3)),
    event_title Nullable(String) CODEC(ZSTD(3)),
    event_description Nullable(String) CODEC(ZSTD(3)),
    location_description Nullable(String) CODEC(ZSTD(3)),
    source_name Nullable(String) CODEC(ZSTD(3)),
    is_synthetic Bool CODEC(ZSTD(3)),
    ingest_run_id String CODEC(ZSTD(3))
)
ENGINE = MergeTree
PARTITION BY event_year
ORDER BY (country_code, h3_r5, event_ts)
SETTINGS allow_nullable_key = 1;

INSERT INTO landslide.events_zstd_sf${sf}
SELECT
    event_id, event_ts, event_date, event_year, event_month, country_code, country_name,
    admin_division, landslide_category, landslide_trigger, landslide_size, landslide_setting,
    location_accuracy_km, fatality_count, injury_count, latitude, longitude, h3_r5, h3_r7,
    event_title, event_description, location_description, source_name, is_synthetic,
    ingest_run_id
FROM hdfs('hdfs://namenode:8020/landslide/canonical/sf=${sf}/*.parquet', 'Parquet');
