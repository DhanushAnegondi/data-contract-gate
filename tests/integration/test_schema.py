import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DB = "schema_probe"

pytestmark = pytest.mark.integration

HOURLY = "insert into mart.wiki_hourly (wiki, hour, events, edits, new_pages, bot_events, "
DAILY = "insert into mart.wiki_daily (wiki, day, events, edits, new_pages, bot_events, "
MEASURES = "distinct_editors, bytes_delta, "
COMMIT = "insert into ops.stream_commit (consumer_id, stream, first_offset, last_offset, "


def psql(sql, db=DB):
    return subprocess.run(
        [
            "docker",
            "exec",
            "dcg-postgres",
            "psql",
            "-X",
            "-tA",
            "-U",
            "dcg_admin",
            "-d",
            db,
            "-c",
            sql,
        ],
        capture_output=True,
        text=True,
    )


def migrate():
    env = {**os.environ, "MIGRATE_DB": DB}
    return subprocess.run(
        ["bash", "docker/migrate.sh"], cwd=ROOT, env=env, capture_output=True, text=True
    )


def attempt(sql, role="dcg_admin"):
    return psql(f"begin; set local role {role}; {sql}; rollback;")


def scalar(sql):
    out = psql(sql)
    assert out.returncode == 0, out.stderr
    return out.stdout.strip()


@pytest.fixture(scope="module", autouse=True)
def migrated():
    psql(f"drop database if exists {DB}", db="postgres")
    psql(f"create database {DB}", db="postgres")
    first = migrate()
    second = migrate()
    yield first, second
    psql(f"drop database {DB}", db="postgres")


def test_second_run_applies_nothing(migrated):
    first, second = migrated
    n_files = len(list((ROOT / "sql/migrations").glob("*.sql")))
    assert (first.returncode, first.stdout.strip()) == (0, f"applied {n_files}"), first.stderr
    assert (second.returncode, second.stdout.strip()) == (0, "applied 0"), second.stderr


def test_commit_row_whose_counts_do_not_add_up_is_rejected():
    insert = COMMIT + "n_in, n_out, n_dlq) values ('v', 'rc.raw', 0, 9, 10, %d, %d)"
    bad = attempt(insert % (6, 3))
    assert bad.returncode != 0 and "n_in_is_out_plus_dlq" in bad.stderr
    assert attempt(insert % (6, 4)).returncode == 0


def test_sparse_commit_row_is_accepted_because_stream_offsets_have_gaps():
    sparse = attempt(COMMIT + "n_in, n_out, n_dlq) values ('v', 'rc.raw', 0, 208, 200, 200, 0)")
    assert sparse.returncode == 0, sparse.stderr


@pytest.mark.parametrize(
    ("hour", "accepted"),
    [("10:00:00+00", True), ("10:00:00.4+00", False), ("10:30:00+00", False)],
)
def test_hourly_row_must_sit_exactly_on_the_hour(hour, accepted):
    out = attempt(
        HOURLY + MEASURES + "final) "
        f"values ('enwiki', timestamptz '2026-12-01 {hour}', 1, 1, 0, 0, 1, 5, false)"
    )
    assert (out.returncode == 0) is accepted
    if not accepted:
        assert "hour_on_the_hour" in out.stderr


@pytest.mark.parametrize(("severity", "accepted"), [("page", True), ("x", False)])
def test_alert_severity_is_info_warn_or_page(severity, accepted):
    out = attempt(
        "insert into ops.alert (at, source, check_id, severity, subject, owner, message, "
        "dedup_key) "
        f"values (timestamptz '2026-12-01 00:00+00', 's', 'c', '{severity}', 'u', 'o', 'm', 'k')"
    )
    assert (out.returncode == 0) is accepted


@pytest.mark.parametrize(
    ("stage", "accepted"),
    [("producer", True), ("validator", True), ("translator", True), ("x", False)],
)
def test_dlq_stage_must_be_a_known_stage(stage, accepted):
    out = attempt(
        "insert into ops.dlq_index (dlq_key, stage, input_stream, rule_id, failed_at) "
        f"values ('{stage}:rc.raw:1', '{stage}', 'rc.raw', 'R006', "
        "timestamptz '2026-12-01 00:00+00')"
    )
    assert (out.returncode == 0) is accepted


def test_only_one_open_halt_per_contract():
    halt = (
        "insert into ops.halt (contract, opened_at, reason, window_in, window_dlq, at_offset, "
        "closed_at) "
        "values ('%s', timestamptz '2026-12-01 00:00+00', 'r', 100, 10, 5, %s)"
    )
    two_open = attempt(halt % ("wiki", "null") + "; " + halt % ("wiki", "null"))
    assert two_open.returncode != 0 and "halt_one_open" in two_open.stderr
    closed_then_open = (
        halt % ("wiki", "timestamptz '2026-12-01 01:00+00'") + "; " + halt % ("wiki", "null")
    )
    assert attempt(closed_then_open).returncode == 0
    other_contract = halt % ("wiki", "null") + "; " + halt % ("other", "null")
    assert attempt(other_contract).returncode == 0


@pytest.mark.parametrize(
    ("table", "key"),
    [("mart.wiki_hourly", "wiki,hour"), ("mart.wiki_daily", "wiki,day")],
)
def test_mart_primary_key_is_the_grain(table, key):
    cols = scalar(
        f"select string_agg(a.attname, ',' order by k.ord) from pg_index i "
        f"cross join unnest(i.indkey) with ordinality k(attnum, ord) "
        f"join pg_attribute a on a.attrelid = i.indrelid and a.attnum = k.attnum "
        f"where i.indrelid = '{table}'::regclass and i.indisprimary"
    )
    assert cols == key


def test_duplicate_daily_grain_is_rejected():
    row = "('enwiki', date '2026-12-01', 1, 1, 0, 0, 1, 5, 7)"
    out = attempt(DAILY + MEASURES + f"max_file_id) values {row}, {row}")
    assert out.returncode != 0 and "wiki_daily_pkey" in out.stderr


def test_dropped_columns_stay_dropped_and_revision_exists():
    cols = scalar(
        "select string_agg(table_name || '.' || column_name, ',' order by table_name, column_name) "
        "from information_schema.columns where table_schema in ('ops', 'mart') "
        "and column_name in ('sha256', 'min_event_ms', 'revision')"
    )
    assert cols == "wiki_daily.revision,wiki_hourly.revision"


def test_reader_selects_mart_and_nothing_in_ops():
    assert attempt("select count(*) from mart.wiki_hourly", "dcg_reader").returncode == 0
    assert attempt("select count(*) from mart.wiki_daily", "dcg_reader").returncode == 0
    denied = attempt("select count(*) from ops.alert", "dcg_reader")
    assert denied.returncode != 0 and "permission denied" in denied.stderr
    ins = attempt("insert into ops.job_watermark (job, value) values ('hourly', 1)", "dcg_reader")
    assert ins.returncode != 0 and "permission denied" in ins.stderr
    wr = attempt("delete from mart.wiki_hourly", "dcg_reader")
    assert wr.returncode != 0 and "permission denied" in wr.stderr


def test_app_reads_and_writes_ops_and_mart():
    daily = (
        DAILY + MEASURES + "max_file_id) values ('enwiki', date '2026-12-01', 1, 1, 0, 0, 1, 5, 7)"
    )
    out = attempt(
        "insert into ops.job_watermark (job, value) values ('hourly', 1); "
        "update ops.job_watermark set value = 2 where job = 'hourly'; "
        "select value from ops.job_watermark where job = 'hourly'; "
        f"{daily}; update mart.wiki_daily set events = 2; delete from mart.wiki_daily",
        "dcg_app",
    )
    assert out.returncode == 0, out.stderr
    denied = attempt("delete from ops.job_watermark", "dcg_app")
    assert denied.returncode != 0 and "permission denied" in denied.stderr


def test_a_later_table_is_granted_by_default_privileges():
    out = attempt(
        "create table ops.later (n int); create table mart.later (n int); "
        "set local role dcg_app; insert into ops.later values (1); "
        "insert into mart.later values (1); "
        "set local role dcg_reader; select * from mart.later"
    )
    assert out.returncode == 0, out.stderr
    denied = attempt(
        "create table ops.later (n int); set local role dcg_reader; select * from ops.later"
    )
    assert denied.returncode != 0 and "permission denied" in denied.stderr
