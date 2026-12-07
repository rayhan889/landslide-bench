from collections.abc import Callable
from functools import partial

from pyspark.errors import PySparkException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import ch
import common as C

RESULTS = "row_parity.json"


def conform(df: DataFrame) -> DataFrame:
    return df.select(*[F.col(f.name).cast(f.dataType) for f in C.CANONICAL_SCHEMA.fields])


SPARK_ARMS: dict[str, Callable[[SparkSession, int], DataFrame]] = {
    "arm_a": lambda spark, sf: spark.read.parquet(C.arm_a_path(sf)),
    "arm_b": lambda spark, sf: spark.table(C.arm_b_table(sf)),
}


def spark_check(spark: SparkSession, arm: str, sf: int) -> dict:
    canonical = conform(spark.read.parquet(C.canonical_path(sf)))
    rows = conform(SPARK_ARMS[arm](spark, sf))
    only_in_arm = rows.exceptAll(canonical).count()
    only_in_canonical = canonical.exceptAll(rows).count()
    return {
        "pass": only_in_arm == 0 and only_in_canonical == 0,
        "only_in_arm": only_in_arm,
        "only_in_canonical": only_in_canonical,
    }


def column_types(arm: str, sf: int) -> list[tuple[str, str]]:
    found = ch.rows(
        f"SELECT name, type FROM system.columns WHERE database = '{ch.DATABASE}' "
        f"AND table = '{ch.table_name(arm, sf)}'"
    )
    types = {r["name"]: r["type"] for r in found}
    return [(name, types[name]) for name in C.CANONICAL_COLUMNS]


def fingerprint_sql(source: str, names: list[str]) -> str:
    return f"SELECT count() AS rows, sum(cityHash64({', '.join(names)})) AS hash FROM {source}"


def cast_source(source: str, columns: list[tuple[str, str]]) -> str:
    casts = ", ".join(f"CAST({name} AS {kind}) AS {name}" for name, kind in columns)
    return f"(SELECT {casts} FROM {source})"


def clickhouse_check(arm: str, sf: int) -> dict:
    columns = column_types(arm, sf)
    names = [name for name, _ in columns]
    got = ch.rows(fingerprint_sql(ch.table(arm, sf), names))[0]
    want = ch.rows(fingerprint_sql(cast_source(ch.canonical_source(sf), columns), names))[0]
    return {"pass": got == want, "arm": got, "canonical": want}


def guarded(check: Callable[[], dict]) -> dict:
    try:
        return check()
    except (RuntimeError, KeyError, PySparkException) as error:
        return {"pass": False, "error": str(error)[:500]}


def run_checks(run_id: str, sf: int, checks: dict[str, Callable[[], dict]]) -> list[str]:
    failed = []
    for arm, check in checks.items():
        result = guarded(check)
        C.record(run_id, RESULTS, arm, sf, result)
        print(f"{arm} sf{sf}: {'PASS' if result['pass'] else 'FAIL'}")
        if not result["pass"]:
            failed.append(f"{arm} sf{sf}")
    return failed


def main() -> None:
    run_id = C.new_run_id()
    spark = C.get_spark("row_parity")
    failed = []
    for sf in C.FACTORS:
        checks = {arm: partial(spark_check, spark, arm, sf) for arm in SPARK_ARMS}
        failed += run_checks(run_id, sf, checks)
    spark.stop()
    for sf in C.FACTORS:
        checks = {arm: partial(clickhouse_check, arm, sf) for arm in ch.TABLES}
        failed += run_checks(run_id, sf, checks)
    total = len(C.FACTORS) * (len(SPARK_ARMS) + len(ch.TABLES))
    if failed:
        raise SystemExit(f"row parity failed: {failed}")
    print(f"OK: row parity {total} of {total}")


if __name__ == "__main__":
    main()
