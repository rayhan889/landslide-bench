import os

import ch
import common as C
import suite as S

RECORDED_SETTINGS = (
    "use_query_cache",
    "use_query_condition_cache",
    "use_iceberg_partition_pruning",
    "use_iceberg_metadata_files_cache",
)
LOG_COLUMNS = "query_duration_ms, read_rows, read_bytes, memory_usage, result_rows"


def effective_settings(arm: str) -> dict[str, str]:
    names = ", ".join(f"'{name}'" for name in RECORDED_SETTINGS)
    found = ch.rows(
        f"SELECT name, value FROM system.settings WHERE name IN ({names})",
        **S.clickhouse_settings(arm),
    )
    return {r["name"]: r["value"] for r in found}


def attach_query_log(runs: list[dict]) -> None:
    ch.query("SYSTEM FLUSH LOGS")
    labels = ", ".join(f"'{run['label']}'" for run in runs)
    found = ch.rows(
        f"SELECT query_id, {LOG_COLUMNS} FROM system.query_log "
        f"WHERE event_date >= yesterday() AND type = 'QueryFinish' AND query_id IN ({labels})"
    )
    by_label = {r.pop("query_id"): r for r in found}
    for run in runs:
        run["metrics"] = by_label.get(run["label"])


def main() -> None:
    sf = int(os.environ["BENCH_SF"])
    run_id = C.new_run_id()
    sqls = {arm: S.queries(ch.table(arm, sf)) for arm in S.CLICKHOUSE_ARMS}
    for arm in S.CLICKHOUSE_ARMS:
        C.update_record(run_id, S.RESULTS, ["settings", arm], effective_settings(arm))

    def execute(arm: str, qid: str, label: str) -> dict:
        settings = S.clickhouse_settings(arm)
        return S.timed_run(lambda: ch.rows(sqls[arm][qid], query_id=label, **settings))

    failed = S.run_suite(sf, S.CLICKHOUSE_ARMS, execute, attach_query_log)
    if failed:
        print(f"FAILED (times dropped): {failed}")


if __name__ == "__main__":
    main()
