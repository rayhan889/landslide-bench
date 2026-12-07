from pyspark.sql import SparkSession

import common as C

PROPERTIES = (
    "'format-version'='2', 'write.format.default'='parquet', "
    "'write.parquet.compression-codec'='zstd'"
)


def columns() -> str:
    return ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in C.CANONICAL_SCHEMA.fields)


def reset(spark: SparkSession, sf: int, table: str | None = None) -> None:
    spark.sql(f"DROP TABLE IF EXISTS {table or C.arm_b_table(sf)} PURGE")


def load(spark: SparkSession, sf: int, table: str | None = None) -> None:
    table = table or C.arm_b_table(sf)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS bench.landslide")
    spark.sql(
        f"CREATE TABLE {table} ({columns()}) USING iceberg "
        f"PARTITIONED BY (event_year) TBLPROPERTIES ({PROPERTIES})"
    )
    spark.sql(f"ALTER TABLE {table} WRITE ORDERED BY {', '.join(C.ARM_SORT_KEYS)}")
    spark.read.parquet(C.canonical_path(sf)).createOrReplaceTempView("canonical")
    spark.sql(f"INSERT INTO {table} SELECT * FROM canonical")


def check(spark: SparkSession, sf: int, rows: int) -> None:
    table = C.arm_b_table(sf)
    assert spark.table(table).count() == rows, f"arm_b sf{sf}: row count differs from {rows}"
    snapshots = spark.sql(f"SELECT count(*) FROM {table}.snapshots").first()[0]
    assert snapshots == 1, f"arm_b sf{sf}: {snapshots} snapshots, expected 1"


if __name__ == "__main__":
    C.run_arm("arm_b", reset, load, check)
