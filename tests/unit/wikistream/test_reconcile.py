from wikistream.reconcile import check

READ = {0, 1, 2, 4, 5}
ROWS = [(0, 2, 3), (4, 5, 2)]


def test_clean_union_dlq_equals_offsets_read_and_the_ledger_counts_them():
    assert check(0, 6, READ, {0, 1, 2, 4}, {5}, ROWS) == ([], [], [], [], 5)


def test_a_read_offset_in_neither_set_is_missing():
    assert check(0, 6, READ, {0, 1, 2}, {5}, ROWS) == ([4], [], [], [], 5)


def test_an_offset_in_both_sets_is_reported():
    assert check(0, 6, READ, {0, 1, 2, 4, 5}, {5}, ROWS) == ([], [5], [], [], 5)


def test_a_claimed_offset_the_log_does_not_hold_is_extra():
    assert check(0, 6, READ, {0, 1, 2, 3, 4}, {5}, ROWS) == ([], [], [3], [], 5)


def test_rows_straddling_the_range_count_only_offsets_read_inside_it():
    assert check(2, 5, {2, 4}, {2}, {4}, ROWS) == ([], [], [], [], 2)


def test_offsets_no_row_covers_and_a_wrong_n_in_are_reported():
    assert check(0, 6, READ, {0, 1, 2, 4}, {5}, [(0, 2, 3)]) == ([], [], [], [4, 5], 3)
    assert check(0, 6, READ, {0, 1, 2, 4}, {5}, [(0, 2, 2), (4, 5, 2)]) == ([], [], [], [], 4)
