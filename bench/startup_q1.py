import os

import common as C
import suite as S


def main() -> None:
    sf = int(os.environ["BENCH_SF"])
    spark = C.get_spark(f"startup_sf{sf}")
    sql = S.queries(S.spark_table("arm_a", sf))["Q1"]
    rows = [row.asDict() for row in spark.sql(sql).collect()]
    got = S.fingerprint(S.normalize(rows))
    want = S.latest_expected(sf)["Q1"]
    print("STARTUP_CHECK", "PASS" if got["sha256"] == want["sha256"] else "FAIL", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
