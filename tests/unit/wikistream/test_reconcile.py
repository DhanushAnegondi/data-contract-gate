from pathlib import Path

from psycopg import IsolationLevel
from tests.fakes import FakeStream

from wikistream import reconcile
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


class _Rows(list):
    def fetchall(self):
        return list(self)

    def fetchone(self):
        return (None,)


class _Conn:
    def __init__(self):
        self.seen = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=()):
        self.seen.append((self.isolation_level, self.read_only))
        return _Rows()


def test_the_ledger_and_dlq_index_are_read_in_one_repeatable_read_only_transaction(monkeypatch):
    conn = _Conn()
    conn.isolation_level = conn.read_only = None
    monkeypatch.setattr(reconcile.psycopg, "connect", lambda dsn: conn)
    monkeypatch.setattr(reconcile, "Stream", lambda url: FakeStream())
    monkeypatch.setenv("CONTRACTS_DIR", str(Path(__file__).parents[3] / "contracts"))
    monkeypatch.setenv("PG_DSN", "x")
    monkeypatch.setenv("RABBITMQ_URL", "x")
    reconcile.main(["--from", "0", "--to", "1"])
    assert conn.seen == [(IsolationLevel.REPEATABLE_READ, True)] * 3
