import json
from pathlib import Path

from pyspark.errors import PySparkException

import ch
import common as C

GOLDEN_RUN = "20261201T124740Z-86e6d0d"
SPARK_SQL = Path(__file__).with_name("golden_spark.sql")
CLICKHOUSE_SQL = Path(__file__).with_name("golden_clickhouse.sql")


def load_golden(sf: int) -> dict:
    return json.loads((C.RUNS_DIR / GOLDEN_RUN / f"golden_sf{sf}.json").read_text())


def normalize(row: dict) -> dict:
    return {key: value if isinstance(value, str) else int(value) for key, value in row.items()}


def measure(run, sql_file: Path, table: str) -> dict:
    totals, years, top = ch.statements(sql_file, table=table)
    return {
        **normalize(run(totals)[0]),
        "rows_per_event_year": {str(r["k"]): int(r["n"]) for r in run(years)},
        "top_countries": [[str(r["k"]), int(r["n"])] for r in run(top)],
    }


def diff(got: dict, want: dict) -> dict:
    return {
        key: {"got": got.get(key), "want": want.get(key)}
        for key in sorted(got.keys() | want.keys())
        if got.get(key) != want.get(key)
    }


def check(run, sql_file: Path, table: str, golden: dict) -> dict:
    try:
        diffs = diff(measure(run, sql_file, table), golden)
    except (RuntimeError, PySparkException) as error:
        return {"pass": False, "error": str(error)[:500]}
    return {"pass": not diffs, "diffs": diffs}


def main() -> None:
    run_id = C.new_run_id()
    spark = C.get_spark("parity")

    def run_spark(sql: str) -> list[dict]:
        return [row.asDict() for row in spark.sql(sql).collect()]

    failed = []
    for sf in C.FACTORS:
        golden = load_golden(sf)
        spark.read.parquet(C.arm_a_path(sf)).createOrReplaceTempView(f"arm_a_sf{sf}")
        arms = [
            ("arm_a", run_spark, SPARK_SQL, f"arm_a_sf{sf}"),
            ("arm_b", run_spark, SPARK_SQL, C.arm_b_table(sf)),
            ("arm_c", ch.rows, CLICKHOUSE_SQL, f"landslide.events_sf{sf}"),
            ("arm_c_prime", ch.rows, CLICKHOUSE_SQL, f"landslide.events_sf{sf}_iceberg"),
        ]
        for arm, run, sql_file, table in arms:
            result = check(run, sql_file, table, golden)
            C.record(run_id, "parity.json", arm, sf, result)
            print(f"{arm} sf{sf}: {'PASS' if result['pass'] else 'FAIL'}")
            if not result["pass"]:
                failed.append(f"{arm} sf{sf}")
    spark.stop()
    if failed:
        raise SystemExit(f"parity failed: {failed}")
    print("OK: parity 8 of 8")


if __name__ == "__main__":
    main()
