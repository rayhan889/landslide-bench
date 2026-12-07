from pyspark.sql import DataFrame, SparkSession

import common as C


def reset(spark: SparkSession, sf: int) -> None:
    C.hdfs_delete(spark, C.arm_a_path(sf))


def write(df: DataFrame, path: str) -> None:
    (
        df.repartition("event_year")
        .sortWithinPartitions(*C.ARM_SORT_KEYS)
        .write.mode("overwrite")
        .option("compression", "zstd")
        .partitionBy("event_year")
        .parquet(path)
    )


def load(spark: SparkSession, sf: int) -> None:
    write(spark.read.parquet(C.canonical_path(sf)), C.arm_a_path(sf))


def check(spark: SparkSession, sf: int, rows: int) -> None:
    back = spark.read.parquet(C.arm_a_path(sf))
    assert back.count() == rows, f"arm_a sf{sf}: row count differs from {rows}"
    assert set(back.columns) == set(C.CANONICAL_COLUMNS), f"arm_a sf{sf}: columns differ"


if __name__ == "__main__":
    C.run_arm("arm_a", reset, load, check)
