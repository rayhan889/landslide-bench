import ch
import common as C
import suite as S


def spark_results(spark, sf: int) -> dict[str, dict[str, dict]]:
    return {
        arm: {
            qid: S.fingerprint(S.normalize([r.asDict() for r in spark.sql(sql).collect()]))
            for qid, sql in S.queries(S.spark_table(arm, sf)).items()
        }
        for arm in S.SPARK_ARMS
    }


def clickhouse_results(sf: int) -> dict[str, dict[str, dict]]:
    return {
        arm: {
            qid: S.fingerprint(S.normalize(ch.rows(sql, **S.clickhouse_settings(arm))))
            for qid, sql in S.queries(ch.table(arm, sf)).items()
        }
        for arm in S.CLICKHOUSE_ARMS
    }


def disagreements(results: dict[str, dict[str, dict]]) -> dict[str, list[str]]:
    reference = results["arm_a"]
    return {
        arm: [qid for qid, got in found.items() if got["sha256"] != reference[qid]["sha256"]]
        for arm, found in results.items()
    }


def main() -> None:
    run_id = C.new_run_id()
    spark = C.get_spark("verify_queries")
    results = {sf: spark_results(spark, sf) for sf in C.FACTORS}
    spark.stop()
    for sf in C.FACTORS:
        results[sf] |= clickhouse_results(sf)
    failed = []
    for sf, by_arm in results.items():
        for arm, found in by_arm.items():
            C.record(run_id, S.RESULTS, f"verify_{arm}", sf, found)
        for arm, qids in disagreements(by_arm).items():
            print(f"{arm} sf{sf}: {'PASS' if not qids else f'FAIL {qids}'}")
            failed += [f"{arm} sf{sf} {qid}" for qid in qids]
    if failed:
        raise SystemExit(f"query results differ from arm_a: {failed}")
    for sf, by_arm in results.items():
        C.update_record(run_id, S.RESULTS, ["expected", f"sf{sf}"], by_arm["arm_a"])
    print(f"OK: {len(results[C.FACTORS[0]]['arm_a'])} queries agree on every arm")


if __name__ == "__main__":
    main()
