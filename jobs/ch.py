import json
import os
import urllib.error
import urllib.request
from pathlib import Path
from string import Template
from urllib.parse import urlencode

URL = "http://clickhouse:8123/"
TIMEOUT_SEC = 3600
DATABASE = "landslide"
TABLES = {
    "arm_c": "events_sf{sf}",
    "arm_c_zstd": "events_zstd_sf{sf}",
    "arm_c_prime": "events_sf{sf}_iceberg",
}


OPS_TABLES = {
    "ops_arm_c": "ops_events_sf{sf}",
    "ops_arm_c_prime": "ops_events_sf{sf}_iceberg",
}


def table_name(arm: str, sf: int) -> str:
    return {**TABLES, **OPS_TABLES}[arm].format(sf=sf)


def table(arm: str, sf: int) -> str:
    return f"{DATABASE}.{table_name(arm, sf)}"


def query(sql: str, **settings) -> str:
    request = urllib.request.Request(
        f"{URL}?{urlencode(settings)}",
        data=sql.encode(),
        headers={
            "X-ClickHouse-User": os.environ["CLICKHOUSE_USER"],
            "X-ClickHouse-Key": os.environ["CLICKHOUSE_PASSWORD"],
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT_SEC) as response:
            return response.read().decode().strip()
    except urllib.error.HTTPError as error:
        raise RuntimeError(error.read().decode()) from error


def rows(sql: str, **settings) -> list[dict]:
    body = query(
        sql, default_format="JSONEachRow", output_format_json_quote_64bit_integers=0, **settings
    )
    return [json.loads(line) for line in body.splitlines()]


def scalar(sql: str) -> str:
    return query(sql)


def statements(sql_file: Path, **values) -> list[str]:
    text = Template(sql_file.read_text()).substitute(**values)
    return [s.strip() for s in text.split(";") if s.strip()]


def canonical_source(sf: int) -> str:
    path = f"hdfs://namenode:8020/landslide/canonical/sf={sf}/*.parquet"
    return f"hdfs('{path}', 'Parquet')"


def canonical_rows(sf: int) -> int:
    return int(scalar(f"SELECT count() FROM {canonical_source(sf)}"))
