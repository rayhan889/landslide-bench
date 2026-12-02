import common as C
from check_parity import diff, normalize
from scale_up import file_count
from verify import max_share_gap, top_n


def test_top_n_breaks_ties_by_key():
    assert top_n({"b": 2, "a": 2, "c": 5}, 2) == [["c", 5], ["a", 2]]


def test_max_share_gap_of_identical_counts_is_zero():
    assert max_share_gap({"a": 1, "b": 3}, {"a": 10, "b": 30}) == 0.0


def test_file_count_rounds_up():
    assert file_count(1) == 1
    assert file_count(750_001) == 2


def test_load_entry_uses_median():
    entry = C.load_entry([3.0, 1.0, 2.0], 100)
    assert entry["median_sec"] == 2.0
    assert entry["rows_per_sec"] == 50


def test_normalize_keeps_text_and_casts_numbers():
    assert normalize({"n": 5.0, "ts": "2017-09-28 19:36:00"}) == {
        "n": 5, "ts": "2017-09-28 19:36:00"
    }


def test_diff_reports_only_differences():
    assert diff({"a": 1, "b": 2}, {"a": 1, "b": 3}) == {"b": {"got": 2, "want": 3}}
