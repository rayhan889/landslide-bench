import report as R


def entry(median: float, low: float, high: float) -> dict:
    return {"median_sec": median, "min_sec": low, "max_sec": high}


def test_fmt_ms_uses_one_decimal_under_ten():
    assert R.fmt_ms(0.0042) == "4.2"
    assert R.fmt_ms(0.1234) == "123"
    assert R.fmt_ms(None) == "–"


def test_overlapping_ranges_are_within_noise():
    assert (
        R.ratio_text("A", entry(0.10, 0.08, 0.15), "B", entry(0.12, 0.09, 0.20)) == "within noise"
    )


def test_separate_ranges_name_the_faster_arm():
    got = R.ratio_text("A", entry(0.100, 0.09, 0.11), "B", entry(0.025, 0.02, 0.03))
    assert got == "B 4.0× faster"


def test_failed_run_has_no_ratio():
    assert R.ratio_text("A", entry(None, None, None), "B", entry(0.1, 0.1, 0.1)) == "–"


def test_md_table_has_header_rule_and_rows():
    assert R.md_table(["a", "b"], [["1", "2"]]) == "| a | b |\n| --- | --- |\n| 1 | 2 |"


def test_ops_cell_for_each_outcome():
    assert R.ops_cell(None) == "–"
    assert R.ops_cell({"supported": False}) == "not supported"
    assert R.ops_cell({"sec": 1.5, "rows_ok": True}) == "1.50 s · count correct"
    assert R.ops_cell({"sec": 1.5, "rows_ok": False}).endswith("COUNT WRONG")
    assert R.ops_cell({"sees_without_recreate": False, "sees_after_recreate": True}) == (
        "sees change after table is created again"
    )


def test_fp_delta_counts_parts_for_clickhouse_and_files_for_the_rest():
    ch = {
        "footprint_before": {"bytes": 1_000_000, "parts": 21},
        "footprint_after": {"bytes": 1_500_000, "parts": 21},
    }
    assert R.fp_delta(ch) == "+0.50 MB, +0 parts"
    iceberg = {
        "footprint_before": {"bytes": 10, "files": 5},
        "footprint_after": {"bytes": 10, "files": 7},
    }
    assert R.fp_delta(iceberg).endswith("+2 files")


def test_bar_path_starts_square_and_ends_rounded():
    path = R.bar_path(10, 5, 100, 20)
    assert path.startswith("M10.0,5.0 h96.0 a4,4")
    assert path.endswith("z")


def test_log_scale_puts_the_low_bound_at_the_left_edge():
    assert R.log_scale(1, 1, 100, 64, 640) == 64
    assert R.log_scale(100, 1, 100, 64, 640) == 704
    assert R.tick_positions(0.8, 120) == [1, 2, 5, 10, 20, 50, 100]


def test_fmt_sec_switches_to_ms_under_a_tenth_of_a_second():
    assert R.fmt_sec(0.003) == "3 ms"
    assert R.fmt_sec(1.5) == "1.50 s"


def test_fp_delta_for_metadata_only_change_shows_no_files():
    entry = {"files_before": {"data": {"files": 23}}, "files_after": {"data": {"files": 23}}}
    assert R.fp_delta(entry) == "+0.00 MB, +0 files"


def test_spread_text_shows_median_and_range_for_repeats():
    assert R.spread_text([0.5, 0.04, 0.1]) == "100 ms [40 ms–0.50 s]"
    assert R.spread_text([0.04]) == "40 ms"


def test_repeat_times_reads_keys_of_one_test_and_arm():
    ops = {"repeats": {"times": {"T2/arm_c/sec": [1, 2], "T2/arm_c/optimize_sec": [3]}}}
    assert R.repeat_times(ops, "T2", "arm_c") == {"sec": [1, 2], "optimize_sec": [3]}
    assert R.repeat_times({}, "T1", "arm_a") == {}
