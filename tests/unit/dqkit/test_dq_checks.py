from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

import dq_seed as s
import pytest

from dqkit import discover, run

CHECKS = Path(__file__).resolve().parents[3] / "dq" / "checks"
DAY = date(2026, 12, 10)


def hour(h):
    return datetime(2026, 12, 10, h, tzinfo=UTC)


def violations(pg, name, *columns):
    cursor = pg.execute((CHECKS / name).read_text())
    names = [c.name for c in cursor.description]
    got = [tuple(row[names.index(c)] for c in columns) for row in cursor.fetchall()]
    return sorted(got, key=str)


def expect(*rows):
    return sorted(rows, key=str)


def test_every_project_check_is_discovered_with_its_severity():
    found = {c.id: (c.severity, c.kind) for c in discover(CHECKS)}
    assert found == {
        "commit_overlaps": ("error", "sql"),
        "daily_stale": ("warn", "sql"),
        "dlq_untriaged_age": ("warn", "sql"),
        "hour_not_final": ("warn", "sql"),
        "hourly_sanity": ("error", "sql"),
        "hourly_vs_daily": ("error", "sql"),
        "landing_files_exist": ("error", "py"),
    }


RECON = ("rule_id", "wiki", "day", "daily_value", "hourly_value")


def test_hourly_vs_daily_passes_when_marts_agree_and_skips_ineligible_days(pg):
    s.reconciled(pg)
    s.ineligible_days(pg)
    assert violations(pg, "hourly_vs_daily.error.sql", *RECON) == []


@pytest.mark.parametrize(
    ("mutation", "expected"),
    [
        (
            "update wiki_daily set events = 11 where wiki = 'enwiki'",
            ("events_differ", "enwiki", DAY, 11, 10),
        ),
        (
            "update wiki_daily set bytes_delta = 99 where wiki = 'dewiki'",
            ("bytes_delta_differ", "dewiki", DAY, 99, -5),
        ),
        (
            "update wiki_daily set distinct_editors = 7 where wiki = 'enwiki'",
            ("distinct_editors_out_of_range", "enwiki", DAY, 7, 6),
        ),
        (
            "update wiki_daily set distinct_editors = 2 where wiki = 'enwiki'",
            ("distinct_editors_out_of_range", "enwiki", DAY, 2, 3),
        ),
        (
            "delete from wiki_hourly where wiki = 'dewiki'",
            ("wiki_missing_in_hourly", "dewiki", DAY, None, None),
        ),
        (
            "delete from wiki_daily where wiki = 'dewiki'",
            ("wiki_missing_in_daily", "dewiki", DAY, None, None),
        ),
    ],
)
def test_hourly_vs_daily_returns_exactly_the_bad_key(pg, mutation, expected):
    s.reconciled(pg)
    s.ineligible_days(pg)
    pg.execute(mutation)
    assert violations(pg, "hourly_vs_daily.error.sql", *RECON) == expect(expected)


def test_daily_stale_passes_with_a_day_that_has_no_daily_yet(pg):
    s.reconciled(pg)
    s.landing_file(pg, 4, "2026-12-11 00:00+00")
    cols = ("rule_id", "day", "daily_max_file_id", "compared_file_id")
    assert violations(pg, "daily_stale.warn.sql", *cols) == []


def test_daily_stale_flags_a_manifest_file_newer_than_the_daily(pg):
    s.reconciled(pg)
    s.landing_file(pg, 3, f"{s.D10} 02:00+00")
    cols = ("rule_id", "day", "daily_max_file_id", "compared_file_id")
    assert violations(pg, "daily_stale.warn.sql", *cols) == expect(
        ("daily_older_than_manifest", DAY, 2, 3)
    )


SANITY = ("rule_id", "wiki", "hour")


def test_hourly_sanity_passes_on_boundary_values(pg):
    s.hourly(pg, "ok", f"{s.D10} 00:00+00", 5, 3, 2, 5, 5, -10)
    assert violations(pg, "hourly_sanity.error.sql", *SANITY) == []


def test_hourly_sanity_returns_one_row_per_broken_rule(pg):
    h = f"{s.D10} 00:00+00"
    s.hourly(pg, "ok", h, 5, 3, 2, 5, 5, -10)
    s.hourly(pg, "neg", h, 5, -1, 0, 0, 0, 0)
    s.hourly(pg, "split", h, 5, 3, 3, 0, 0, 0)
    s.hourly(pg, "bots", h, 5, 0, 0, 6, 0, 0)
    s.hourly(pg, "eds", h, 5, 0, 0, 0, 6, 0)
    s.hourly(pg, "", h, 1, 0, 0, 0, 0, 0)
    assert violations(pg, "hourly_sanity.error.sql", *SANITY) == expect(
        ("negative_measure", "neg", hour(0)),
        ("edits_new_pages_exceed_events", "split", hour(0)),
        ("bot_events_exceed_events", "bots", hour(0)),
        ("distinct_editors_exceed_events", "eds", hour(0)),
        ("empty_wiki", "", hour(0)),
    )


def seed_finality(pg):
    s.landing_file(pg, 1, f"{s.D10} 00:00+00", s.H0_MS + 32_400_000, s.H0_MS + 7_800_000)
    s.landing_file(pg, 2, f"{s.D10} 01:00+00", s.H0_MS + 36_000_000, s.H0_MS + 36_000_000)
    s.watermark(pg, 1)
    s.hourly(pg, "w", f"{s.D10} 00:00+00", 1, 1, 0, 0, 1, 0, final=True)
    s.hourly(pg, "w", f"{s.D10} 01:00+00", 1, 1, 0, 0, 1, 0, final=True)
    s.hourly(pg, "w", f"{s.D10} 02:00+00", 1, 1, 0, 0, 1, 0, final=False)


def test_hour_not_final_passes_at_the_boundary_and_ignores_unprocessed_files(pg):
    seed_finality(pg)
    assert violations(pg, "hour_not_final.warn.sql", "rule_id", "wiki", "hour") == []


def test_hour_not_final_flags_an_overdue_hour(pg):
    seed_finality(pg)
    pg.execute("update wiki_hourly set final = false where hour = %s", (hour(1),))
    assert violations(pg, "hour_not_final.warn.sql", "rule_id", "wiki", "hour") == expect(
        ("hour_not_final", "w", hour(1))
    )


def test_dlq_untriaged_age_passes_inside_24h_or_triaged(pg):
    s.dlq(pg, "k2", 23)
    s.dlq(pg, "k3", 30, triage="discarded")
    assert violations(pg, "dlq_untriaged_age.warn.sql", "rule_id", "dlq_key") == []


def test_dlq_untriaged_age_flags_only_the_old_untriaged_key(pg):
    s.dlq(pg, "k1", 25)
    s.dlq(pg, "k2", 23)
    s.dlq(pg, "k3", 30, triage="discarded")
    assert violations(pg, "dlq_untriaged_age.warn.sql", "rule_id", "dlq_key") == expect(
        ("untriaged_over_24h", "k1")
    )


OVERLAPS = ("rule_id", "consumer_id", "stream", "first_offset", "previous_max_last_offset")


def test_commit_overlaps_passes_gaps_because_stream_offsets_are_sparse(pg):
    for first, last in [(0, 9), (12, 19), (20, 29)]:
        s.commit(pg, "lander", "rc.clean", first, last)
    s.commit(pg, "lander", "rc.v2", 0, 9, n=7)
    s.commit(pg, "lander", "rc.v2", 10, 19, n=4)
    for first, last in [(0, 4), (5, 9)]:
        s.commit(pg, "validator", "rc.raw", first, last)
    s.commit(pg, "validator", "rc.v2", 100, 104)
    assert violations(pg, "commit_overlaps.error.sql", *OVERLAPS) == []


def test_commit_overlaps_flags_a_commit_starting_at_or_before_the_previous_end(pg):
    s.commit(pg, "lander", "rc.clean", 0, 9)
    s.commit(pg, "lander", "rc.clean", 9, 19)
    s.commit(pg, "validator", "rc.raw", 0, 9)
    s.commit(pg, "validator", "rc.raw", 8, 15)
    assert violations(pg, "commit_overlaps.error.sql", *OVERLAPS) == expect(
        ("offset_overlap", "lander", "rc.clean", 9, 9),
        ("offset_overlap", "validator", "rc.raw", 8, 9),
    )


def test_commit_overlaps_reports_every_commit_inside_an_earlier_wide_one(pg):
    s.commit(pg, "lander", "rc.clean", 0, 100, n=40)
    s.commit(pg, "lander", "rc.clean", 10, 20, n=11)
    s.commit(pg, "lander", "rc.clean", 30, 40, n=11)
    assert violations(pg, "commit_overlaps.error.sql", *OVERLAPS) == expect(
        ("offset_overlap", "lander", "rc.clean", 10, 100),
        ("offset_overlap", "lander", "rc.clean", 30, 100),
    )


def run_py_check(pg):
    check = next(c for c in discover(CHECKS) if c.id == "landing_files_exist")
    run_id = uuid4()
    [(_, count)] = run(pg, [check], run_id)
    sample = pg.execute("select sample from dq_result where run_id = %s", (run_id,)).fetchone()[0]
    return count, sample


def test_landing_files_exist_passes_for_relative_and_absolute_paths(pg, tmp_path, monkeypatch):
    monkeypatch.setenv("LANDING_DIR", str(tmp_path))
    (tmp_path / "a.parquet").write_bytes(b"x")
    absolute = tmp_path / "b.parquet"
    absolute.write_bytes(b"x")
    s.landing_file(pg, 1, f"{s.D10} 00:00+00", path="a.parquet")
    s.landing_file(pg, 2, f"{s.D10} 01:00+00", path=str(absolute))
    assert run_py_check(pg) == (0, None)


def test_landing_files_exist_flags_the_missing_file(pg, tmp_path, monkeypatch):
    monkeypatch.setenv("LANDING_DIR", str(tmp_path))
    (tmp_path / "a.parquet").write_bytes(b"x")
    s.landing_file(pg, 1, f"{s.D10} 00:00+00", path="a.parquet")
    s.landing_file(pg, 2, f"{s.D10} 01:00+00", path="gone.parquet")
    assert run_py_check(pg) == (
        1,
        [{"rule_id": "landing_file_missing", "file_id": 2, "path": "gone.parquet"}],
    )


def test_hourly_vs_daily_fails_when_daily_exists_and_the_hourly_watermark_row_is_missing(pg):
    s.landing_file(pg, 1, f"{s.D10} 00:00+00")
    s.hourly(pg, "enwiki", f"{s.D10} 00:00+00", 4, 3, 1, 1, 3, 40)
    s.daily(pg, "enwiki", s.D10, 999, 7, 2, 3, 5, 100, 1)
    assert violations(pg, "hourly_vs_daily.error.sql", *RECON) == expect(
        ("hourly_watermark_missing", None, DAY, None, None)
    )


def test_hourly_vs_daily_fails_for_a_due_day_with_hourly_rows_and_no_daily(pg):
    s.reconciled(pg)
    pg.execute("delete from wiki_daily")
    pg.execute(
        "update landing_file set max_event_ms = %s, max_produced_at_ms = %s",
        (s.H0_MS + 176_400_000, s.H0_MS + 176_400_000),
    )
    assert violations(pg, "hourly_vs_daily.error.sql", *RECON) == expect(
        ("daily_missing_for_due_day", None, DAY, None, None)
    )


def test_hourly_vs_daily_waits_for_the_daily_until_the_day_is_due(pg):
    s.reconciled(pg)
    pg.execute("delete from wiki_daily")
    pg.execute(
        "update landing_file set max_event_ms = %s, max_produced_at_ms = %s",
        (s.H0_MS + 176_399_999, s.H0_MS + 176_399_999),
    )
    assert violations(pg, "hourly_vs_daily.error.sql", *RECON) == []


STALE = ("rule_id", "day", "daily_max_file_id", "compared_file_id")


def test_daily_stale_reports_the_days_hourly_vs_daily_skips(pg):
    s.reconciled(pg)
    s.ineligible_days(pg)
    assert violations(pg, "daily_stale.warn.sql", *STALE) == expect(
        ("daily_older_than_manifest", date(2026, 12, 8), 2, 6),
        ("daily_ahead_of_hourly", date(2026, 12, 9), 5, 2),
    )


def test_daily_stale_reports_a_daily_when_the_hourly_watermark_row_is_missing(pg):
    s.reconciled(pg)
    pg.execute("delete from job_watermark")
    assert violations(pg, "daily_stale.warn.sql", *STALE) == expect(
        ("daily_without_hourly_watermark", DAY, 2, None)
    )


def test_hour_not_final_reports_hourly_rows_without_a_watermark_row(pg):
    seed_finality(pg)
    pg.execute("delete from job_watermark")
    assert violations(pg, "hour_not_final.warn.sql", "rule_id", "wiki", "hour") == expect(
        ("hourly_watermark_missing", None, None)
    )
