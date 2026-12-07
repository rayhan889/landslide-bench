from datetime import date, datetime

import sample_stats
import suite as S


def test_queries_are_named_from_their_header():
    found = S.queries("t")
    assert list(found)[:4] == ["Q1", "Q2", "Q3a", "Q3b"]
    assert "FROM t" in found["Q1"]


def test_normalize_matches_spark_and_clickhouse_forms():
    spark = {"ts": datetime(2010, 1, 1), "d": date(2010, 1, 2), "km": 5.0, "b": True,
             "x": 0.10000000149011612, "n": None}
    clickhouse = {"ts": "2010-01-01 00:00:00.000000", "d": "2010-01-02", "km": 5, "b": True,
                  "x": 0.1, "n": None}
    assert S.normalize([spark]) == S.normalize([clickhouse])


def test_fingerprint_ignores_column_order():
    assert S.fingerprint([{"a": 1, "b": 2}])["sha256"] == S.fingerprint([{"b": 2, "a": 1}])["sha256"]


def test_rotate_shifts_arm_order():
    assert S.rotate(["a", "b", "c"], 1) == ["b", "c", "a"]
    assert S.rotate(["a", "b", "c"], 3) == ["a", "b", "c"]


def test_checked_drops_time_of_wrong_result():
    want = S.fingerprint([{"n": 1}])
    assert S.checked({"sec": 0.5, "result": [{"n": 1}]}, want)["sec"] == 0.5
    wrong = S.checked({"sec": 0.5, "result": [{"n": 2}]}, want)
    assert wrong["pass"] is False and wrong["sec"] is None


def test_summary_uses_passing_runs_only():
    runs = [{"sec": 3.0, "pass": True}, {"sec": 1.0, "pass": True}, {"sec": None, "pass": False}]
    got = S.summary(runs)
    assert (got["pass"], got["median_sec"], got["min_sec"], got["max_sec"]) == (False, 2.0, 1.0, 3.0)


def test_epoch_reads_docker_nanoseconds():
    assert sample_stats.epoch("1970-01-01T00:00:01.5Z") == 1.5
    assert sample_stats.epoch("1970-01-01T00:00:02Z") == 2.0


def test_peaks_cover_a_run_shorter_than_one_window():
    samples = [
        {"service": "c", "read": 10.0, "cpu_ns": 0, "mem_bytes": 100},
        {"service": "c", "read": 10.5, "cpu_ns": 250_000_000, "mem_bytes": 300},
    ]
    windows = sample_stats.windows(samples)["c"]
    assert windows[0]["cpu_pct"] == 50.0
    assert sample_stats.peaks(windows, 10.1, 10.2) == {
        "peak_cpu_pct": 50.0, "peak_mem_bytes": 300, "windows": 1,
    }
    assert sample_stats.peaks(windows, 11.0, 11.1)["windows"] == 0


def test_clickhouse_caches_are_off_for_every_arm():
    for arm in S.CLICKHOUSE_ARMS:
        settings = S.clickhouse_settings(arm)
        assert settings["use_query_cache"] == 0
        assert settings["use_query_condition_cache"] == 0
    assert S.clickhouse_settings("arm_c_prime")["use_iceberg_partition_pruning"] == 1
