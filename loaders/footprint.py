from pyspark.sql import SparkSession

import ch
import common as C


def summarize(files: list[tuple[str, int]], suffix: str = "") -> dict:
    kept = [size for name, size in files if name.endswith(suffix)]
    return {"bytes": sum(kept), "files": len(kept)}


def clickhouse(arm: str, sf: int) -> dict:
    row = ch.rows(
        "SELECT sum(bytes_on_disk) AS bytes, count() AS files, "
        "sum(data_uncompressed_bytes) AS uncompressed_bytes FROM system.parts "
        f"WHERE database = '{ch.DATABASE}' AND table = '{ch.table_name(arm, sf)}' AND active"
    )[0]
    return {
        "bytes": row["bytes"],
        "parts": row["files"],
        "uncompressed_bytes": row["uncompressed_bytes"],
    }


def iceberg(spark: SparkSession, base: str) -> dict:
    data = summarize(C.hdfs_files(spark, f"{base}/data"), ".parquet")
    metadata = summarize(C.hdfs_files(spark, f"{base}/metadata"))
    return {
        "bytes": data["bytes"] + metadata["bytes"],
        "files": data["files"] + metadata["files"],
        "data": data,
        "metadata": metadata,
    }


def arm_b(spark: SparkSession, sf: int) -> dict:
    return iceberg(spark, C.arm_b_path(sf))


def measure(spark: SparkSession, sf: int) -> dict[str, dict]:
    canonical = summarize(C.hdfs_files(spark, C.canonical_path(sf)), ".parquet")
    return {
        "canonical": canonical,
        "arm_a": summarize(C.hdfs_files(spark, C.arm_a_path(sf)), ".parquet"),
        "arm_b": arm_b(spark, sf),
        "arm_c": clickhouse("arm_c", sf),
        "arm_c_zstd": clickhouse("arm_c_zstd", sf),
        "arm_c_prime": {"bytes": 0, "files": 0},
    }


def main() -> None:
    run_id = C.new_run_id()
    spark = C.get_spark("footprint")
    for sf in C.FACTORS:
        for arm, entry in measure(spark, sf).items():
            C.record(run_id, "footprint.json", arm, sf, entry)
        print(f"footprint sf{sf} done")
    spark.stop()


if __name__ == "__main__":
    main()
