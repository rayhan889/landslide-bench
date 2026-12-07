"""Operations tests T1 to T3 (plan step 9), SF100 only, on ops_* copies of arms A, B and C.

T1 add a column, T2 delete one country, T3 read the table as it was before T2.
C' is a ClickHouse table over B's ops copy, so it shows how ClickHouse sees B's changes.
Run through `make ops`. Results go to results/runs/<RUN_ID>/ops.json.

The whole sequence runs OPS_REPEATS times (default 3), each time on freshly built copies.
The last repetition writes the detailed entries. Every repetition adds its write times to
`repeats`, so the report can show median, min and max.
"""

import os
import statistics
from collections.abc import Callable
from dataclasses import dataclass, field

from pyspark.errors import PySparkException
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

import arm_a
import arm_b
import ch
import common as C
import footprint
import suite as S

SF = 100
COUNTRY = "GB"
NEW_COLUMN = "reviewed"
OBSERVED_QUERIES = ("Q1", "Q4", "Q5")
LATENCY_RUNS = 3
RESULTS = "ops.json"
REPEATS = int(os.environ.get("OPS_REPEATS", "3"))
TIME_KEYS = ("sec", "optimize_sec")
ARMS = ("arm_a", "arm_b", "arm_c", "arm_c_prime")
SOURCE_C = "arm_c"
DELETE_MODE = "write.delete.mode"
FILE_CONTENT = {0: "data", 1: "position_deletes", 2: "equality_deletes"}


@dataclass
class Ops:
    spark: SparkSession
    run_id: str
    a_path: str
    b_table: str = C.ops_arm_b_table(SF)
    b_path: str = C.ops_arm_b_path(SF)
    c_table: str = ch.table("ops_arm_c", SF)
    cp_table: str = ch.table("ops_arm_c_prime", SF)
    final: bool = True
    times: dict[str, list[float]] = field(default_factory=dict)

    def record(self, test: str, arm: str, entry: dict) -> None:
        for key in TIME_KEYS:
            if key in entry:
                self.times.setdefault(f"{test}/{arm}/{key}", []).append(entry[key])
        if self.final:
            C.update_record(self.run_id, RESULTS, [test, arm], entry)

    def save_repeats(self, done: int) -> None:
        C.update_record(self.run_id, RESULTS, ["repeats"], {"count": done, "times": self.times})


def safe(fn: Callable[[], dict]) -> dict:
    try:
        return fn()
    except (RuntimeError, AssertionError, PySparkException) as error:
        return {"supported": False, "error": str(error)[:500]}


def spark_scalar(ops: Ops, sql: str) -> int:
    return int(ops.spark.sql(sql).first()[0])


def spark_table_of(ops: Ops, arm: str) -> str:
    return f"parquet.`{ops.a_path}`" if arm == "arm_a" else ops.b_table


def clickhouse_table_of(ops: Ops, arm: str) -> str:
    return ops.c_table if arm == "arm_c" else ops.cp_table


def run_query(ops: Ops, arm: str, sql: str) -> list[dict]:
    if arm in ("arm_a", "arm_b"):
        return [row.asDict() for row in ops.spark.sql(sql).collect()]
    return ch.rows(sql, **S.clickhouse_settings(arm))


def table_of(ops: Ops, arm: str) -> str:
    return spark_table_of(ops, arm) if arm in ("arm_a", "arm_b") else clickhouse_table_of(ops, arm)


def observe(ops: Ops, arm: str) -> dict:
    """Row count, deleted-country count and Q1, Q4, Q5 warm median latency for one arm."""
    table = table_of(ops, arm)
    sqls = S.queries(table)
    latency = {}
    for qid in OBSERVED_QUERIES:
        run_query(ops, arm, sqls[qid])
        runs = [
            S.timed_run(lambda sql=sqls[qid]: run_query(ops, arm, sql)) for _ in range(LATENCY_RUNS)
        ]
        latency[qid] = statistics.median(r["sec"] for r in runs)
    rows = int(run_query(ops, arm, sqls["Q1"])[0]["n"])
    gone = run_query(
        ops, arm, f"SELECT count(*) AS n FROM {table} WHERE country_code = '{COUNTRY}'"
    )
    return {"rows": rows, "country_rows": int(gone[0]["n"]), "latency_sec": latency}


def has_column(ops: Ops, arm: str) -> bool:
    if arm in ("arm_a", "arm_b"):
        return (
            NEW_COLUMN in ops.spark.sql(f"SELECT * FROM {spark_table_of(ops, arm)} LIMIT 0").columns
        )
    table = clickhouse_table_of(ops, arm)
    found = ch.rows(
        "SELECT name FROM system.columns "
        f"WHERE database = '{ch.DATABASE}' AND table = '{table.split('.')[1]}'"
    )
    return NEW_COLUMN in {r["name"] for r in found}


def iceberg_files(ops: Ops) -> dict:
    found = ops.spark.sql(
        "SELECT content, count(*) AS files, sum(file_size_in_bytes) AS bytes "
        f"FROM {ops.b_table}.files GROUP BY content"
    ).collect()
    return {FILE_CONTENT[r["content"]]: {"files": r["files"], "bytes": r["bytes"]} for r in found}


def footprints(ops: Ops) -> dict[str, dict]:
    return {
        "arm_a": footprint.summarize(C.hdfs_files(ops.spark, ops.a_path), ".parquet"),
        "arm_b": {**footprint.iceberg(ops.spark, ops.b_path), "by_content": iceberg_files(ops)},
        "arm_c": footprint.clickhouse("ops_arm_c", SF),
    }


def recreate_cprime(ops: Ops) -> None:
    ch.query(f"DROP TABLE IF EXISTS {ops.cp_table} SYNC")
    ch.query(f"CREATE TABLE {ops.cp_table} ENGINE = IcebergHDFS('{ops.b_path}', 'Parquet')")


def setup(ops: Ops) -> dict:
    """Create the four ops copies from the parity-checked data. Returns timings."""
    spark = ops.spark
    C.hdfs_delete(spark, ops.a_path)
    arm_b.reset(spark, SF, ops.b_table)
    ch.query(f"DROP TABLE IF EXISTS {ops.c_table} SYNC")
    ch.query(f"DROP TABLE IF EXISTS {ops.cp_table} SYNC")
    timings = {}
    timings["arm_a"] = C.timed(
        lambda: arm_a.write(spark.read.parquet(C.canonical_path(SF)), ops.a_path)
    )
    timings["arm_b"] = C.timed(lambda: arm_b.load(spark, SF, ops.b_table))
    spark.sql(f"ALTER TABLE {ops.b_table} SET TBLPROPERTIES ('{DELETE_MODE}'='merge-on-read')")
    source = ch.table(SOURCE_C, SF)
    ch.query(f"CREATE TABLE {ops.c_table} AS {source}")
    timings["arm_c"] = C.timed(
        lambda: ch.query(f"INSERT INTO {ops.c_table} SELECT * FROM {source}")
    )
    ch.query(f"OPTIMIZE TABLE {ops.c_table} FINAL")
    recreate_cprime(ops)
    return timings


def settings_in_force(ops: Ops) -> dict:
    shown = ops.spark.sql(f"SHOW TBLPROPERTIES {ops.b_table}").collect()
    properties = {row[0]: row[1] for row in shown}
    return {
        f"arm_b {DELETE_MODE}": properties.get(DELETE_MODE),
        "ops_tables": [ops.a_path, ops.b_table, ops.c_table],
    }


def cprime_view(ops: Ops, check: Callable[[], bool]) -> dict:
    """Does C' see B's change as it is, and after the C' table is created again?"""
    as_is = safe(lambda: {"ok": check()})
    entry = {"sees_without_recreate": as_is.get("ok", False), "as_is": as_is}
    if not entry["sees_without_recreate"]:
        recreate_cprime(ops)
        after = safe(lambda: {"ok": check()})
        entry["sees_after_recreate"] = after.get("ok", False)
        entry["after_recreate"] = after
    return entry


def t1_add_column(ops: Ops, before: dict) -> None:
    spark = ops.spark
    print("T1 arm_a: rewrite every file")
    new_path = f"{ops.a_path}_t1"
    C.hdfs_delete(spark, new_path)
    frame = spark.read.parquet(ops.a_path).withColumn(NEW_COLUMN, F.lit(None).cast("boolean"))
    sec = C.timed(lambda: arm_a.write(frame, new_path))
    ops.a_path = new_path
    after = observe(ops, "arm_a")
    ops.record(
        "T1",
        "arm_a",
        {
            "sec": sec,
            "method": "rewrite all files to a new folder",
            "has_column": has_column(ops, "arm_a"),
            "rows_ok": after["rows"] == before["arm_a"]["rows"],
            **after,
            "footprint_added": footprint.summarize(C.hdfs_files(spark, new_path), ".parquet"),
        },
    )
    print("T1 arm_b: ALTER TABLE ADD COLUMN")
    files_before = iceberg_files(ops)
    sec = C.timed(lambda: spark.sql(f"ALTER TABLE {ops.b_table} ADD COLUMN {NEW_COLUMN} boolean"))
    after = observe(ops, "arm_b")
    ops.record(
        "T1",
        "arm_b",
        {
            "sec": sec,
            "method": "metadata only",
            "has_column": has_column(ops, "arm_b"),
            "rows_ok": after["rows"] == before["arm_b"]["rows"],
            **after,
            "files_before": files_before,
            "files_after": iceberg_files(ops),
        },
    )
    print("T1 arm_c: ALTER TABLE ADD COLUMN")
    parts_before = footprint.clickhouse("ops_arm_c", SF)
    sec = C.timed(
        lambda: ch.query(f"ALTER TABLE {ops.c_table} ADD COLUMN {NEW_COLUMN} Nullable(Bool)")
    )
    after = observe(ops, "arm_c")
    ops.record(
        "T1",
        "arm_c",
        {
            "sec": sec,
            "method": "metadata only",
            "has_column": has_column(ops, "arm_c"),
            "rows_ok": after["rows"] == before["arm_c"]["rows"],
            **after,
            "footprint_before": parts_before,
            "footprint_after": footprint.clickhouse("ops_arm_c", SF),
        },
    )
    print("T1 arm_c_prime: C' over B after its ALTER")
    view = cprime_view(ops, lambda: has_column(ops, "arm_c_prime"))
    ops.record("T1", "arm_c_prime", {**view, **safe(lambda: observe(ops, "arm_c_prime"))})


def not_deleted(column: str = "country_code") -> Column:
    return ~F.col(column).eqNullSafe(F.lit(COUNTRY))


def rewrite_years(ops: Ops, years: list[int]) -> None:
    """Rewrite only the year folders that hold the country: write to staging, then swap.

    A year whose rows are all deleted has no staged folder, so its folder is only removed.
    """
    spark = ops.spark
    stage = f"{ops.a_path}_t2_stage"
    C.hdfs_delete(spark, stage)
    frame: DataFrame = spark.read.parquet(ops.a_path).where(F.col("event_year").isin(years))
    arm_a.write(frame.where(not_deleted()), stage)
    for year in years:
        C.hdfs_delete(spark, f"{ops.a_path}/event_year={year}")
        if C.hdfs_files(spark, f"{stage}/event_year={year}"):
            C.hdfs_rename(spark, f"{stage}/event_year={year}", f"{ops.a_path}/event_year={year}")
    C.hdfs_delete(spark, stage)


def t2_delete_country(ops: Ops, before: dict) -> dict:
    spark = ops.spark
    deleted = before["arm_c"]["country_rows"]
    snapshot = spark_scalar(
        ops, f"SELECT snapshot_id FROM {ops.b_table}.snapshots ORDER BY committed_at DESC LIMIT 1"
    )
    footprints_before = footprints(ops)
    print(f"T2 delete {deleted} rows of {COUNTRY}")

    years = [
        r[0]
        for r in spark.sql(
            f"SELECT DISTINCT event_year FROM parquet.`{ops.a_path}` "
            f"WHERE country_code = '{COUNTRY}'"
        ).collect()
    ]
    sec = C.timed(lambda: rewrite_years(ops, years))
    after = observe(ops, "arm_a")
    ops.record(
        "T2",
        "arm_a",
        {
            "sec": sec,
            "method": "rewrite the year folders that hold the country",
            "years_rewritten": len(years),
            "rows_ok": after["rows"] == before["arm_a"]["rows"] - deleted,
            **after,
            "footprint_before": footprints_before["arm_a"],
            "footprint_after": footprints(ops)["arm_a"],
        },
    )

    sec = C.timed(lambda: spark.sql(f"DELETE FROM {ops.b_table} WHERE country_code = '{COUNTRY}'"))
    after = observe(ops, "arm_b")
    ops.record(
        "T2",
        "arm_b",
        {
            "sec": sec,
            "method": "DELETE FROM, merge-on-read",
            "rows_ok": after["rows"] == before["arm_b"]["rows"] - deleted,
            **after,
            "footprint_before": footprints_before["arm_b"],
            "footprint_after": footprints(ops)["arm_b"],
        },
    )

    sec = C.timed(lambda: ch.query(f"DELETE FROM {ops.c_table} WHERE country_code = '{COUNTRY}'"))
    after_delete = observe(ops, "arm_c")
    optimize_sec = C.timed(lambda: ch.query(f"OPTIMIZE TABLE {ops.c_table} FINAL"))
    after_optimize = observe(ops, "arm_c")
    ops.record(
        "T2",
        "arm_c",
        {
            "sec": sec,
            "optimize_sec": optimize_sec,
            "method": "lightweight DELETE FROM, then OPTIMIZE FINAL",
            "rows_ok": after_optimize["rows"] == before["arm_c"]["rows"] - deleted
            and after_delete["rows"] == after_optimize["rows"],
            "after_delete": after_delete,
            "after_optimize": after_optimize,
            "footprint_before": footprints_before["arm_c"],
            "footprint_after": footprints(ops)["arm_c"],
        },
    )

    expected = before["arm_b"]["rows"] - deleted
    view = cprime_view(
        ops, lambda: int(ch.scalar(f"SELECT count() FROM {ops.cp_table}")) == expected
    )
    ops.record("T2", "arm_c_prime", {**view, **safe(lambda: observe(ops, "arm_c_prime"))})
    return {"snapshot_before_t2": snapshot, "deleted": deleted}


def t3_time_travel(ops: Ops, before: dict, facts: dict) -> None:
    snapshot, rows_before = facts["snapshot_before_t2"], before["arm_b"]["rows"]
    ops.record(
        "T3", "arm_a", {"supported": False, "note": "a Parquet folder keeps no earlier version"}
    )
    ops.record("T3", "arm_c", {"supported": False, "note": "MergeTree keeps no snapshots"})

    def spark_side() -> dict:
        query = f"SELECT count(*) FROM {ops.b_table} VERSION AS OF {snapshot}"
        found: list[int] = []
        sec = C.timed(lambda: found.append(spark_scalar(ops, query)))
        return {"supported": True, "sec": sec, "rows": found[0], "rows_ok": found[0] == rows_before}

    ops.record("T3", "arm_b", safe(spark_side))

    def clickhouse_side() -> dict:
        sql = f"SELECT count() AS n FROM {ops.cp_table}"
        found = []
        sec = C.timed(lambda: found.append(ch.rows(sql, iceberg_snapshot_id=snapshot)))
        rows = int(found[0][0]["n"])
        return {"supported": True, "sec": sec, "rows": rows, "rows_ok": rows == rows_before}

    ops.record("T3", "arm_c_prime", safe(clickhouse_side))
    ops.record("T3", "facts", {"snapshot_id": snapshot, "rows_before_t2": rows_before})


def run_once(ops: Ops) -> None:
    timings = setup(ops)
    if ops.final:
        C.update_record(ops.run_id, RESULTS, ["setup"], {"sec": timings, **settings_in_force(ops)})
    before = {arm: observe(ops, arm) for arm in ARMS}
    if ops.final:
        C.update_record(
            ops.run_id, RESULTS, ["baseline"], {"observed": before, "footprint": footprints(ops)}
        )
    t1_add_column(ops, before)
    facts = t2_delete_country(ops, before)
    t3_time_travel(ops, before, facts)


def main() -> None:
    run_id = C.new_run_id()
    spark = C.get_spark("ops_tests")
    ops = Ops(spark, run_id, C.ops_arm_a_path(SF))
    for rep in range(REPEATS):
        print(f"--- repetition {rep + 1} of {REPEATS}")
        ops.a_path = C.ops_arm_a_path(SF)
        ops.final = rep == REPEATS - 1
        run_once(ops)
        ops.save_repeats(rep + 1)
    spark.stop()
    print(f"ops tests done: {C.RUNS_DIR / run_id / RESULTS}")


if __name__ == "__main__":
    main()
