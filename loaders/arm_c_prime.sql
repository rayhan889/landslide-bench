CREATE DATABASE IF NOT EXISTS landslide;

DROP TABLE IF EXISTS landslide.events_sf${sf}_iceberg SYNC;

CREATE TABLE landslide.events_sf${sf}_iceberg
ENGINE = IcebergHDFS('hdfs://namenode:8020/landslide/warehouse/landslide/events_sf${sf}', 'Parquet');
