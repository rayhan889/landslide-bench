#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
DC="docker compose"
SPARK="$DC exec -T spark-master /opt/spark/bin/spark-submit /workspace/scripts/smoke_iceberg.py"
CH="$DC exec -T clickhouse clickhouse-client --user $CLICKHOUSE_USER --password $CLICKHOUSE_PASSWORD"

echo "[1/4] ClickHouse runs in UTC with the memory cap"
[ "$($CH -q "SELECT timezone()")" = "UTC" ] \
  || { echo "ClickHouse timezone is not UTC: mount conf/clickhouse/config.d/utc.xml and restart"; exit 1; }
[ "$($CH -q "SELECT value FROM system.server_settings WHERE name = 'max_server_memory_usage'")" = "5368709120" ] \
  || { echo "max_server_memory_usage is not 5368709120"; exit 1; }

trap '$SPARK drop >/dev/null 2>&1 || true' EXIT

echo "[2/4] Spark creates an Iceberg table, inserts rows and reads them back"
$SPARK create

echo "[3/4] ClickHouse reads the same Iceberg table"
n=$($CH -q "SELECT count() FROM icebergHDFS('hdfs://namenode:8020/landslide/warehouse/smoke/t', 'Parquet')")
[ "$n" = "3" ] || { echo "expected 3 rows, ClickHouse read $n"; exit 1; }

echo "[4/4] Timestamps match"
ts=$($CH -q "SELECT formatDateTime(max(ts), '%Y-%m-%d %H:%i:%S') FROM icebergHDFS('hdfs://namenode:8020/landslide/warehouse/smoke/t', 'Parquet')")
[ "$ts" = "2017-09-28 19:36:00" ] || { echo "expected 2017-09-28 19:36:00, ClickHouse read $ts"; exit 1; }

echo "OK: Iceberg works end to end"
