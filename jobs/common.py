import json
import os
import statistics
import time
from collections.abc import Callable
from contextlib import contextmanager
from datetime import UTC, datetime
from functools import partial
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    ByteType,
    DateType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SCHEMA_VERSION = "schema_v1"
EXPORT_DATE = "2016-03-07"

HDFS_ROOT = "hdfs://namenode:8020/landslide"
LANDING_CSV = f"{HDFS_ROOT}/landing/glc/export={EXPORT_DATE}/glc.csv"
QUARANTINE_ROOT = f"{HDFS_ROOT}/quarantine"
RUNS_DIR = Path("/workspace/results/runs")


def canonical_path(sf: int) -> str:
    return f"{HDFS_ROOT}/canonical/sf={sf}"


def arm_a_path(sf: int) -> str:
    return f"{HDFS_ROOT}/arm_a/sf={sf}"


def arm_b_table(sf: int) -> str:
    return f"bench.landslide.events_sf{sf}"


def arm_b_path(sf: int) -> str:
    return f"{HDFS_ROOT}/warehouse/landslide/events_sf{sf}"

def ops_arm_a_path(sf: int) -> str:
    return f"{HDFS_ROOT}/ops/arm_a/sf={sf}"


def ops_arm_b_table(sf: int) -> str:
    return f"bench.landslide.ops_events_sf{sf}"


def ops_arm_b_path(sf: int) -> str:
    return f"{HDFS_ROOT}/warehouse/landslide/ops_events_sf{sf}"


RAW_ROW_COUNT = None
RAW_COLUMNS = [
    "source_name", "source_link", "event_id", "event_date", "event_time", "event_title",
    "event_description", "location_description", "location_accuracy", "landslide_category",
    "landslide_trigger", "landslide_size", "landslide_setting", "fatality_count",
    "injury_count", "storm_name", "photo_link", "notes", "event_import_source",
    "event_import_id", "country_name", "country_code", "admin_division_name",
    "admin_division_population", "gazeteer_closest_point", "gazeteer_distance",
    "submitted_date", "created_date", "last_edited_date", "longitude", "latitude",
]

DATE_PATTERNS = ["M/d/yyyy h:mm:ss a", "M/d/yyyy H:mm", "yyyy-MM-dd'T'HH:mm:ss"]

ENUMS: dict[str, list[str]] = {
    "landslide_category": [
        "complex", "creep", "debris_flow", "earth_flow", "lahar", "landslide", "mudslide",
        "other", "riverbank_collapse", "rock_fall", "snow_avalanche", "topple",
        "translational_slide", "unknown",
    ],
    "landslide_trigger": [
        "construction", "continuous_rain", "dam_embankment_collapse", "downpour", "earthquake",
        "flooding", "freeze_thaw", "leaking_pipe", "mining", "monsoon", "no_apparent_trigger",
        "other", "rain", "snowfall_snowmelt", "tropical_cyclone", "unknown", "vibration", "volcano",
    ],
    "landslide_size": [
        "catastrophic", "large", "medium", "small", "unknown", "very_large",
    ],
    "landslide_setting": [
        "above_coast", "above_river", "above_road", "below_road", "bluff", "burned_area",
        "deforested_slope", "engineered_slope", "mine", "natural_slope", "other",
        "retaining_wall", "unknown", "urban",
    ],
}

CANONICAL_SCHEMA = StructType([
    StructField("event_id", LongType()),
    StructField("event_ts", TimestampType()),
    StructField("event_date", DateType()),
    StructField("event_year", ShortType()),
    StructField("event_month", ByteType()),
    StructField("country_code", StringType()),
    StructField("country_name", StringType()),
    StructField("admin_division", StringType()),
    StructField("landslide_category", StringType()),
    StructField("landslide_trigger", StringType()),
    StructField("landslide_size", StringType()),
    StructField("landslide_setting", StringType()),
    StructField("location_accuracy_km", FloatType()),
    StructField("fatality_count", IntegerType()),
    StructField("injury_count", IntegerType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("h3_r5", LongType()),
    StructField("h3_r7", LongType()),
    StructField("event_title", StringType()),
    StructField("event_description", StringType()),
    StructField("location_description", StringType()),
    StructField("source_name", StringType()),
    StructField("is_synthetic", BooleanType()),
    StructField("ingest_run_id", StringType()),
])
CANONICAL_COLUMNS = [f.name for f in CANONICAL_SCHEMA.fields]
SORT_KEYS = ["country_code", "h3_r5", "event_ts", "event_id"]
ARM_SORT_KEYS = ["country_code", "h3_r5", "event_ts"]
FACTORS = (1, 100)
REPETITIONS = 3


def assert_schema(df: DataFrame) -> None:
    got = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
    want = [(f.name, f.dataType.simpleString()) for f in CANONICAL_SCHEMA.fields]
    assert got == want, f"not {SCHEMA_VERSION}:\n got  {got}\n want {want}"


def clean_str(c: Column) -> Column:
    return F.nullif(F.trim(c), F.lit(""))


def snake(c: Column) -> Column:
    s = F.regexp_replace(F.lower(F.trim(c)), r"[^a-z0-9]+", "_")
    return F.nullif(F.regexp_replace(s, r"^_+|_+$", ""), F.lit(""))


def parse_ts(c: Column, patterns: list[str]) -> Column:
    return F.coalesce(*[F.try_to_timestamp(c, F.lit(p)) for p in patterns])


def accuracy_km(c: Column) -> Column:
    s = F.lower(F.trim(c))
    km = F.regexp_extract(s, r"^(\d+(?:\.\d+)?)\s*km$", 1)
    return (
        F.when(s == "exact", F.lit(0.0))
        .when(km != "", km.try_cast("double"))
        .cast("float")
    )


def get_spark(app_name: str) -> SparkSession:
    return SparkSession.builder.appName(app_name).getOrCreate()


def new_run_id() -> str:
    if os.environ.get("RUN_ID"):
        return os.environ["RUN_ID"]
    ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    return f"{ts}-{os.environ.get('GIT_COMMIT', 'nogit')}"


IMAGE_VARS = (
    "SPARK_VERSION", "SPARK_BASE_IMAGE", "ICEBERG_VERSION", "HADOOP_VERSION",
    "HADOOP_JRE_IMAGE", "CLICKHOUSE_IMAGE", "UV_VERSION",
)
LIMIT_VARS = (
    "NAMENODE_CPUS", "NAMENODE_MEM", "DATANODE_CPUS", "DATANODE_MEM",
    "SPARK_MASTER_CPUS", "SPARK_MASTER_MEM", "SPARK_WORKER_CPUS", "SPARK_WORKER_MEM",
    "SPARK_WORKER_CORES", "SPARK_WORKER_MEMORY", "CLICKHOUSE_CPUS", "CLICKHOUSE_MEM",
)


def env_subset(names: tuple[str, ...]) -> dict[str, str]:
    return {name: os.environ[name] for name in names if name in os.environ}


def run_config() -> dict:
    return {
        "images": env_subset(IMAGE_VARS),
        "limits": env_subset(LIMIT_VARS),
        "input_file": LANDING_CSV,
        "input_sha256": os.environ.get("INPUT_SHA256") or None,
        "git_dirty": {"true": True, "false": False}.get(os.environ.get("GIT_DIRTY")), # type: ignore
    }


class RunLog:
    def __init__(self, run_id: str):
        self.path = RUNS_DIR / run_id / "run.json"
        self.data = json.loads(self.path.read_text()) if self.path.exists() else {
            "run_id": run_id, "git_commit": os.environ.get("GIT_COMMIT", "nogit"),
            "schema_version": SCHEMA_VERSION, "steps_sec": {}, "counts": {},
        }
        self.data.setdefault("config", run_config())

    @contextmanager
    def step(self, name: str):
        t0 = time.perf_counter()
        try:
            yield
        finally:
            self.data["steps_sec"][name] = round(time.perf_counter() - t0, 3)

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(self.data, indent=2, default=str))


def hdfs_files(spark: SparkSession, path: str) -> list[tuple[str, int]]:
    p = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return []
    found = fs.listFiles(p, True)
    files = []
    while found.hasNext():
        status = found.next()
        files.append((status.getPath().getName(), status.getLen()))
    return files


def hdfs_delete(spark: SparkSession, path: str) -> None:
    p = spark._jvm.org.apache.hadoop.fs.Path(path)
    p.getFileSystem(spark._jsc.hadoopConfiguration()).delete(p, True)


def hdfs_rename(spark: SparkSession, src: str, dst: str) -> None:
    source = spark._jvm.org.apache.hadoop.fs.Path(src)
    target = spark._jvm.org.apache.hadoop.fs.Path(dst)
    fs = source.getFileSystem(spark._jsc.hadoopConfiguration())
    fs.mkdirs(target.getParent())
    assert fs.rename(source, target), f"rename failed: {src} -> {dst}"


def timed(fn: Callable[[], object]) -> float:
    start = time.perf_counter()
    fn()
    return round(time.perf_counter() - start, 3)


def load_entry(seconds: list[float], rows: int) -> dict:
    median = statistics.median(seconds)
    return {"seconds": seconds, "median_sec": median, "rows_per_sec": round(rows / median)}


def update_record(run_id: str, name: str, keys: list[str], entry: object) -> None:
    path = RUNS_DIR / run_id / name
    data = json.loads(path.read_text()) if path.exists() else {
        "run_id": run_id, "config": run_config(),
    }
    node = data
    for key in keys[:-1]:
        node = node.setdefault(key, {})
    node[keys[-1]] = entry
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, default=str))


def record(run_id: str, name: str, arm: str, sf: int, entry: dict) -> None:
    update_record(run_id, name, [arm, f"sf{sf}"], entry)


def run_arm(
    arm: str,
    reset: Callable[[SparkSession, int], None],
    load: Callable[[SparkSession, int], None],
    check: Callable[[SparkSession, int, int], None],
) -> None:
    run_id = new_run_id()
    spark = get_spark(arm)
    for sf in FACTORS:
        rows = spark.read.parquet(canonical_path(sf)).count()
        seconds = []
        for _ in range(REPETITIONS):
            reset(spark, sf)
            seconds.append(timed(partial(load, spark, sf)))
        check(spark, sf, rows)
        record(run_id, "loads.json", arm, sf, load_entry(seconds, rows))
        print(f"{arm} sf{sf}: {seconds}")
    spark.stop()
