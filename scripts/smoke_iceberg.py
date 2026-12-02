import sys

from pyspark.sql import SparkSession

TABLE = "bench.smoke.t"
ROWS = 3

spark = SparkSession.builder.appName("smoke_iceberg").getOrCreate()
action = sys.argv[1]

if action == "create":
    spark.sql("CREATE NAMESPACE IF NOT EXISTS bench.smoke")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(
        f"CREATE TABLE {TABLE} (id bigint, name string, ts timestamp, year int) "
        "USING iceberg PARTITIONED BY (year) "
        "TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd')"
    )
    spark.sql(
        f"INSERT INTO {TABLE} VALUES "
        "(1, 'a', timestamp'2017-09-28 19:36:00', 2017), "
        "(2, 'b', timestamp'2016-01-02 03:04:05', 2016), "
        "(3, NULL, timestamp'1988-11-07 00:00:00', 1988)"
    )
    back = spark.table(TABLE).count()
    assert back == ROWS, f"spark read {back} rows, expected {ROWS}"
    print(f"spark wrote and read {back} rows from {TABLE}")
else:
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql("DROP NAMESPACE IF EXISTS bench.smoke")
    print(f"dropped {TABLE}")

spark.stop()
