import math

from obskit import (
    Result,
    dlq_age,
    dlq_depth,
    freshness,
    gap_count,
    gaps,
    missing_values,
    null_rate,
    violation_rate,
)


def test_freshness_300s_old_is_at_the_limit_and_ok():
    r = freshness("rc.clean", newest_ms=1_000_000, now_ms=1_300_000, max_age_s=300)
    assert r == Result("freshness", "rc.clean", 300.0, 300.0, True)


def test_freshness_301s_old_breaches():
    r = freshness("rc.clean", newest_ms=1_000_000, now_ms=1_301_000, max_age_s=300)
    assert (r.value, r.ok) == (301.0, False)


def test_freshness_with_no_record_is_infinitely_old():
    r = freshness("rc.clean", newest_ms=None, now_ms=1_000_000, max_age_s=300)
    assert math.isinf(r.value) and not r.ok


def test_null_rate_one_in_hundred_is_at_the_limit():
    r = null_rate("user", nulls=1, total=100, max_pct=1.0)
    assert r == Result("null_rate", "user", 1.0, 1.0, True)


def test_null_rate_two_in_hundred_breaches():
    r = null_rate("user", nulls=2, total=100, max_pct=1.0)
    assert (r.value, r.ok) == (2.0, False)


def test_null_rate_of_no_rows_is_zero_and_ok():
    r = null_rate("user", nulls=0, total=0, max_pct=1.0)
    assert (r.value, r.ok) == (0.0, True)


def test_violation_rate_five_in_thousand_breaches_a_tenth_of_a_percent():
    r = violation_rate("validator", n_dlq=5, n_in=1000, max_pct=0.1)
    assert r == Result("violation_rate", "validator", 0.5, 0.1, False)


def test_violation_rate_one_in_thousand_is_at_the_limit():
    r = violation_rate("validator", n_dlq=1, n_in=1000, max_pct=0.1)
    assert r.ok


def test_gaps_reports_the_hole_between_two_ranges():
    assert gaps([(0, 3), (5, 8)]) == [(3, 5)]


def test_gaps_sorts_its_input():
    assert gaps([(5, 8), (0, 3)]) == [(3, 5)]


def test_gaps_merges_overlaps_before_looking_for_holes():
    assert gaps([(0, 5), (3, 8), (10, 12)]) == [(8, 10)]


def test_gaps_ignores_a_range_nested_in_an_earlier_one():
    assert gaps([(0, 10), (2, 3), (12, 13)]) == [(10, 12)]


def test_gaps_of_touching_ranges_or_nothing_is_empty():
    assert gaps([(0, 3), (3, 5)]) == []
    assert gaps([]) == []


def test_dlq_age_of_empty_dlq_is_zero():
    r = dlq_age("rc.dlq", oldest_failed_ms=None, now_ms=10_000_000, max_age_s=86_400)
    assert (r.value, r.ok) == (0.0, True)


def test_dlq_age_one_day_is_at_the_limit_and_a_second_more_breaches():
    now = 200_000_000
    assert dlq_age("rc.dlq", now - 86_400_000, now, 86_400).ok
    assert not dlq_age("rc.dlq", now - 86_401_000, now, 86_400).ok


def test_dlq_depth_at_limit_ok_one_over_breaches():
    assert dlq_depth("rc.dlq", depth=10, max_depth=10) == Result(
        "dlq_depth", "rc.dlq", 10.0, 10.0, True
    )
    assert not dlq_depth("rc.dlq", depth=11, max_depth=10).ok


def test_missing_values_counts_expected_but_unseen():
    r = missing_values("wikis", expected={"a", "b", "c"}, seen={"a", "c", "z"})
    assert r == Result("missing_values", "wikis", 1.0, 0.0, False)


def test_missing_values_none_missing_is_ok_even_with_extras():
    assert missing_values("wikis", {"a"}, {"a", "z"}).ok


def test_gap_count_sums_the_missing_hours_of_every_hole():
    r = gap_count("mart", [(0, 3), (5, 8), (10, 12)])
    assert r == Result("gaps", "mart", 4.0, 0.0, False)


def test_gap_count_of_contiguous_ranges_is_ok():
    assert gap_count("mart", [(0, 3), (3, 5)]) == Result("gaps", "mart", 0.0, 0.0, True)
