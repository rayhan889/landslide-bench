import os

from pyspark.sql import DataFrame

import common as C
import suite as S

SCAN_METRICS = {
    "files_read": ("numFiles", "resultDataFiles"),
    "bytes_read": ("filesSize", "totalDataFileSize"),
    "scan_rows": ("numOutputRows",),
}


def plan_nodes(node):
    yield node
    kind = node.getClass().getSimpleName()
    if kind == "AdaptiveSparkPlanExec":
        yield from plan_nodes(node.executedPlan())
    elif kind.endswith("QueryStageExec"):
        yield from plan_nodes(node.plan())
    children = node.children()
    for i in range(children.size()):
        yield from plan_nodes(children.apply(i))


def scan_metrics(df: DataFrame) -> dict:
    raw: dict[str, int] = {}
    for node in plan_nodes(df._jdf.queryExecution().executedPlan()):
        if "Scan" not in node.nodeName():
            continue
        found = node.metrics().iterator()
        while found.hasNext():
            pair = found.next()
            raw[pair._1()] = raw.get(pair._1(), 0) + pair._2().value()
    picked = {
        name: sum(raw[key] for key in keys if key in raw) for name, keys in SCAN_METRICS.items()
    }
    return {**picked, "scan": raw}


def main() -> None:
    sf = int(os.environ["BENCH_SF"])
    spark = C.get_spark(f"bench_sf{sf}_{os.environ['BENCH_MODE']}")
    sqls = {arm: S.queries(S.spark_table(arm, sf)) for arm in S.SPARK_ARMS}

    def execute(arm: str, qid: str, label: str) -> dict:
        spark.sparkContext.setJobDescription(label)
        frames = []

        def collect() -> list:
            frames.append(spark.sql(sqls[arm][qid]))
            return frames[0].collect()

        run = S.timed_run(collect)
        run["result"] = [row.asDict() for row in run["result"]]
        run["metrics"] = scan_metrics(frames[0])
        return run

    failed = S.run_suite(sf, S.SPARK_ARMS, execute)
    spark.stop()
    if failed:
        print(f"FAILED (times dropped): {failed}")


if __name__ == "__main__":
    main()
