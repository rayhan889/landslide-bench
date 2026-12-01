import math

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

import common as C
from ingest_normalize import h3_udf

SCALE_FACTORS = (100,)
ID_STRIDE = 1 << 32
MAX_JITTER_KM = 25.0
MAX_SHIFT_DAYS = 30
KM_PER_DEGREE = 111.32
MIN_COS_LATITUDE = 0.01
ROWS_PER_FILE = 750_000
SECONDS_PER_DAY = 86_400
HASH_BUCKETS = 1_000_000


def unit(salt: str) -> Column:
    hashed = F.xxhash64(F.col("event_id"), F.col("copy"), F.lit(salt))
    return F.pmod(hashed, F.lit(HASH_BUCKETS)) / F.lit(float(HASH_BUCKETS))


def signed(salt: str) -> Column:
    return unit(salt) * 2 - 1


def jitter_radius_km() -> Column:
    accuracy = F.coalesce(F.col("location_accuracy_km").cast("double"), F.lit(MAX_JITTER_KM))
    return F.least(accuracy, F.lit(MAX_JITTER_KM))


def jittered_latitude() -> Column:
    offset = signed("lat") * jitter_radius_km() / F.lit(KM_PER_DEGREE)
    moved = F.col("latitude") + offset
    return F.greatest(F.lit(-90.0), F.least(F.lit(90.0), moved))


def jittered_longitude() -> Column:
    cos_lat = F.greatest(F.cos(F.radians(F.col("latitude"))), F.lit(MIN_COS_LATITUDE))
    offset = signed("lon") * jitter_radius_km() / (F.lit(KM_PER_DEGREE) * cos_lat)
    return F.pmod(F.col("longitude") + offset + 180.0, F.lit(360.0)) - 180.0


def shifted_timestamp(cap: str) -> Column:
    days = F.floor(unit("day") * (2 * MAX_SHIFT_DAYS + 1)) - MAX_SHIFT_DAYS
    moved = (F.col("event_ts").cast("long") + days * SECONDS_PER_DAY).cast("timestamp")
    stays_in_year = F.year(moved) == F.year(F.col("event_ts"))
    before_cap = F.to_date(moved) <= F.lit(cap).cast("date")
    return F.when(stays_in_year & before_cap, moved).otherwise(F.col("event_ts"))


def when_copy(synthetic: Column, original: str) -> Column:
    return F.when(F.col("copy") > 0, synthetic).otherwise(F.col(original))


def with_copies(sf1: DataFrame, factor: int) -> DataFrame:
    copies = sf1.sparkSession.range(factor).withColumnRenamed("id", "copy")
    return sf1.crossJoin(F.broadcast(copies))


def perturb(df: DataFrame, cap: str) -> DataFrame:
    return (
        df.withColumn("event_id", F.col("event_id") + F.col("copy") * F.lit(ID_STRIDE))
        .withColumn("latitude", when_copy(jittered_latitude(), "latitude"))
        .withColumn("longitude", when_copy(jittered_longitude(), "longitude"))
        .withColumn("event_ts", when_copy(shifted_timestamp(cap), "event_ts"))
    )


def rederive(df: DataFrame, run_id: str) -> DataFrame:
    return (
        df.withColumn("event_date", F.to_date("event_ts"))
        .withColumn("event_year", F.year("event_ts").cast("smallint"))
        .withColumn("event_month", F.month("event_ts").cast("tinyint"))
        .withColumn("h3_r5", h3_udf(5)("latitude", "longitude"))  # type: ignore
        .withColumn("h3_r7", h3_udf(7)("latitude", "longitude"))  # type: ignore
        .withColumn("is_synthetic", F.col("copy") > 0)
        .withColumn("ingest_run_id", F.lit(run_id))
        .select(*C.CANONICAL_COLUMNS)
    )


def scale(sf1: DataFrame, factor: int, run_id: str, cap: str) -> DataFrame:
    return rederive(perturb(with_copies(sf1, factor), cap), run_id)


def file_count(rows: int) -> int:
    return max(1, math.ceil(rows / ROWS_PER_FILE))


def write_sorted(df: DataFrame, path: str, files: int) -> None:
    (
        df.repartitionByRange(files, *C.SORT_KEYS)
        .sortWithinPartitions(*C.SORT_KEYS)
        .write.mode("overwrite")
        .option("compression", "zstd")
        .parquet(path)
    )


def build_factor(
    spark, log: C.RunLog, run_id: str, sf1: DataFrame, sf1_rows: int, cap: str, factor: int
) -> int:
    expected = sf1_rows * factor
    with log.step(f"scale_write_sf{factor}"):
        out = scale(sf1, factor, run_id, cap)
        C.assert_schema(out)
        write_sorted(out, C.canonical_path(factor), file_count(expected))
    back = spark.read.parquet(C.canonical_path(factor))
    C.assert_schema(back)
    rows = back.count()
    assert rows == expected, f"sf{factor}: read back {rows} rows, expected {expected}"
    log.data["counts"][f"sf{factor}_rows"] = rows
    return rows


def main() -> None:
    run_id = C.new_run_id()
    log = C.RunLog(run_id)
    spark = C.get_spark("scale_up")

    sf1 = spark.read.parquet(C.canonical_path(1)).cache()
    C.assert_schema(sf1)
    sf1_rows = sf1.count()
    assert sf1_rows > 0, f"{C.canonical_path(1)} is empty: run make ingest first"

    cap = sf1.agg(F.max("event_date")).first()[0].isoformat()
    log.data["counts"]["scale_date_cap"] = cap

    written = tuple(
        build_factor(spark, log, run_id, sf1, sf1_rows, cap, factor) for factor in SCALE_FACTORS
    )
    log.save()
    print(f"OK: {dict(zip(SCALE_FACTORS, written))}, run record {log.path}")
    spark.stop()


if __name__ == "__main__":
    main()
