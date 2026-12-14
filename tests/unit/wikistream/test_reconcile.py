from wikistream.reconcile import check

ALL = set(range(11))


def test_every_offset_clean_or_dead_and_ledger_contiguous_passes():
    assert check(0, 11, ALL - {10}, {10}, [(0, 4), (5, 10)]) == ([], [], [])


def test_an_offset_in_neither_set_is_missing():
    assert check(0, 11, ALL - {9, 10}, {10}, [(0, 10)]) == ([9], [], [])


def test_an_offset_in_both_sets_is_reported():
    assert check(0, 11, ALL, {10}, [(0, 10)]) == ([], [10], [])


def test_ledger_rows_are_clamped_to_the_range_and_holes_reported():
    assert check(5, 8, {5, 6, 7}, set(), [(0, 6), (7, 20)]) == ([], [], [])
    assert check(0, 11, ALL, set(), [(0, 4), (6, 8)]) == ([], [], [(5, 5), (9, 10)])
