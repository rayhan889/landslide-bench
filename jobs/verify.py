import json
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

import common as C

FACTORS = (1, 100)
SHARE_TOLERANCE = 0.005
TOP_COUNTRIES = 10
TS_FORMAT = "yyyy-MM-dd HH:mm:ss"


def schema_pairs(fields) -> list[tuple[str, str]]:
    return [(f.name, f.dataType.simpleString()) for f in fields]


def schema_matches(df: DataFrame) -> bool:
    return schema_pairs(df.schema.fields) == schema_pairs(C.CANONICAL_SCHEMA.fields)


def count_by(df: DataFrame, column: str) -> dict[str, int]:
    rows = df.groupBy(column).count().collect()
    return {"null" if r[column] is None else str(r[column]): int(r["count"]) for r in rows}


def distributions(df: DataFrame) -> dict[str, dict[str, int]]:
    return {"year": count_by(df, "event_year"), "country": count_by(df, "country_code")}


def top_n(counts: dict[str, int], n: int) -> list[list]:
    ranked = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))
    return [[key, value] for key, value in ranked[:n]]


def totals(df: DataFrame) -> dict:
    row = df.agg(
        F.count("*").alias("total_rows"),
        F.coalesce(F.sum("fatality_count"), F.lit(0)).alias("sum_fatalities"),
        F.coalesce(F.sum("injury_count"), F.lit(0)).alias("sum_injuries"),
        F.countDistinct("h3_r5").alias("distinct_h3_r5"),
        F.date_format(F.min("event_ts"), TS_FORMAT).alias("min_event_ts"),
        F.date_format(F.max("event_ts"), TS_FORMAT).alias("max_event_ts"),
    ).first()
    return row.asDict()


def golden(df: DataFrame, dists: dict[str, dict[str, int]]) -> dict:
    by_year = dict(sorted(dists["year"].items()))
    return {
        **totals(df),
        "rows_per_event_year": by_year,
        "top_countries": top_n(dists["country"], TOP_COUNTRIES),
    }


def integrity(df: DataFrame) -> dict:
    in_range = F.col("latitude").between(-90, 90) & F.col("longitude").between(-180, 180)
    row = df.agg(
        F.count("*").alias("rows"),
        F.countDistinct("event_id").alias("distinct_ids"),
        F.count(F.when(F.col("h3_r5").isNull() | F.col("h3_r7").isNull(), 1)).alias("null_h3"),
        F.count(F.when(~F.coalesce(in_range, F.lit(False)), 1)).alias("bad_coordinates"),
        F.count(F.when(F.col("is_synthetic"), 1)).alias("synthetic_rows"),
    ).first()
    return row.asDict()


def measure(spark, log: C.RunLog, factor: int) -> dict:
    with log.step(f"verify_sf{factor}"):
        df = spark.read.parquet(C.canonical_path(factor))
        dists = distributions(df)
        return {
            "schema_ok": schema_matches(df),
            "integrity": integrity(df),
            "distributions": dists,
            "golden": json.loads(json.dumps(golden(df, dists))),
        }


def shares(counts: dict[str, int]) -> dict[str, float]:
    total = sum(counts.values())
    return {key: value / total for key, value in counts.items()} if total else {}


def max_share_gap(left: dict[str, int], right: dict[str, int]) -> float:
    a, b = shares(left), shares(right)
    return max((abs(a.get(k, 0.0) - b.get(k, 0.0)) for k in a.keys() | b.keys()), default=0.0)


def failures(factor: int, measured: dict, baseline: dict) -> list[str]:
    got, base = measured["integrity"], baseline["integrity"]
    expected_rows = base["rows"] * factor
    checks = {
        "schema_v1": measured["schema_ok"],
        "row_count": got["rows"] == expected_rows,
        "unique_event_id": got["distinct_ids"] == got["rows"],
        "no_null_h3": got["null_h3"] == 0,
        "coordinates_in_range": got["bad_coordinates"] == 0,
        "synthetic_rows": got["synthetic_rows"] == expected_rows - base["rows"],
        "max_event_date_bound": (
            measured["golden"]["max_event_ts"][:10] <= baseline["golden"]["max_event_ts"][:10]
        ),
        "year_shares": max_share_gap(
            measured["distributions"]["year"], baseline["distributions"]["year"]
        ) <= SHARE_TOLERANCE,
        "country_shares": max_share_gap(
            measured["distributions"]["country"], baseline["distributions"]["country"]
        ) <= SHARE_TOLERANCE,
    }
    return sorted(name for name, ok in checks.items() if not ok)


def golden_path(run_id: str, factor: int) -> Path:
    return C.RUNS_DIR / run_id / f"golden_sf{factor}.json"


def previous_golden(factor: int) -> dict | None:
    found = sorted(C.RUNS_DIR.glob(f"*/golden_sf{factor}.json"))
    return json.loads(found[-1].read_text()) if found else None


def rerun_identical(factor: int, current: dict) -> bool | None:
    previous = previous_golden(factor)
    return None if previous is None else previous == current


def save_golden(run_id: str, factor: int, current: dict) -> None:
    path = golden_path(run_id, factor)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(current, indent=2, sort_keys=True))


def report(run_id: str, measured: dict[int, dict], factor: int) -> dict:
    current = measured[factor]["golden"]
    identical = rerun_identical(factor, current)
    problems = failures(factor, measured[factor], measured[1])
    if identical is not False and not problems:
        save_golden(run_id, factor, current)
    return {"failures": problems, "rerun_identical": identical, "total_rows": current["total_rows"]}


def main() -> None:
    run_id = C.new_run_id()
    log = C.RunLog(run_id)
    spark = C.get_spark("verify")

    measured = {factor: measure(spark, log, factor) for factor in FACTORS}
    reports = {factor: report(run_id, measured, factor) for factor in FACTORS}

    log.data["verification"] = {f"sf{factor}": r for factor, r in reports.items()}
    log.save()

    print(json.dumps(log.data["verification"], indent=2))
    bad = [f for f, r in reports.items() if r["failures"] or r["rerun_identical"] is False]
    if bad:
        raise SystemExit(f"verification failed for scale factors {bad}")
    print(f"OK: golden files in {C.RUNS_DIR / run_id}")
    spark.stop()


if __name__ == "__main__":
    main()
