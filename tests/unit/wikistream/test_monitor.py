import os
from datetime import UTC, datetime, timedelta
from importlib.resources import files
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from wikistream import monitor

ADMIN_DSN = os.environ.get(
    "DCG_TEST_ADMIN_DSN", "postgresql://dcg_admin:dcg_dev_admin@127.0.0.1:5432/dcg"
)
DDL = (
    (files("obskit") / "schema.sql").read_text()
    + """
create schema mart;
create table ops.stream_commit (
  consumer_id text not null, stream text not null, first_offset bigint not null,
  n_in int not null, n_out int not null, n_dlq int not null, committed_at timestamptz not null);
create table ops.dlq_index (
  dlq_key text primary key, failed_at timestamptz not null, triage text);
create table mart.wiki_hourly (
  wiki text not null, hour timestamptz not null, final boolean not null, primary key (wiki, hour));
"""
)

NOW = datetime(2026, 12, 14, 12, 30, tzinfo=UTC)
NOW_MS = 1_797_251_400_000
assert NOW.timestamp() * 1000 == NOW_MS
MIN = timedelta(minutes=1)
HOUR = timedelta(hours=1)
H11 = NOW.replace(minute=0) - HOUR


@pytest.fixture
def scratch_dsn():
    try:
        admin = psycopg.connect(ADMIN_DSN, autocommit=True, connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("dcg-postgres is not reachable")
    name = f"m15_{uuid4().hex[:10]}"
    admin.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
    dsn = ADMIN_DSN.rsplit("/", 1)[0] + "/" + name
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(DDL)
    try:
        yield dsn
    finally:
        admin.execute(sql.SQL("drop database {} with (force)").format(sql.Identifier(name)))
        admin.close()


@pytest.fixture
def pg(scratch_dsn):
    with psycopg.connect(scratch_dsn, autocommit=True) as conn:
        yield conn


def metric(pg, at, name, value):
    pg.execute("insert into ops.metric values (%s, %s, '{}', %s)", (at, name, value))


def commit(pg, at, n_in, n_dlq, stream="rc.raw", first=0):
    pg.execute(
        "insert into ops.stream_commit values ('validator', %s, %s, %s, %s, %s, %s)",
        (stream, first, n_in, n_in - n_dlq, n_dlq, at),
    )


def dlq(pg, key, failed_at, triage=None):
    pg.execute("insert into ops.dlq_index values (%s, %s, %s)", (key, failed_at, triage))


def mart_hours(pg, hours, final=True):
    for wiki in ("enwiki", "dewiki"):
        for h in hours:
            pg.execute("insert into mart.wiki_hourly values (%s, %s, %s)", (wiki, h, final))


def by_check(results):
    assert len({r.check_id for r in results}) == len(results)
    return {r.check_id: r for r in results}


def seed_healthy(pg):
    metric(pg, NOW - MIN, "max_produced_at_ms", NOW_MS - 60_000)
    metric(pg, NOW - MIN, "clean_rows", 1000)
    metric(pg, NOW - MIN, "null_user_rows", 5)
    metric(pg, NOW - 10 * MIN, "clean_rows", 1000)
    metric(pg, NOW - 10 * MIN, "null_user_rows", 900)
    commit(pg, NOW - MIN, n_in=1000, n_dlq=1)
    commit(pg, NOW - 10 * MIN, n_in=1000, n_dlq=500, first=1000)
    dlq(pg, "validator:rc.raw:7", NOW - HOUR)
    dlq(pg, "validator:rc.raw:3", NOW - 3 * HOUR, triage="replayed")
    dlq(pg, "validator:rc.raw:9", NOW - 10 * MIN)
    commit(pg, NOW - MIN, n_in=10_000, n_dlq=0, stream="rc.clean", first=5000)
    mart_hours(pg, [H11 - 2 * HOUR, H11 - HOUR, H11])


def test_healthy_stack_passes_every_check_with_hand_derived_values(pg):
    seed_healthy(pg)
    got = by_check(monitor.collect(pg, NOW))
    assert {k: (r.value, r.ok) for k, r in got.items()} == {
        "freshness": (60.0, True),
        "null_rate": (0.5, True),
        "violation_rate": (0.1, True),
        "dlq_depth": (2.0, True),
        "dlq_age": (3600.0, True),
        "gaps": (0.0, True),
        "missing_values": (0.0, True),
    }


def seed_breached(pg):
    metric(pg, NOW - MIN, "max_produced_at_ms", NOW_MS - 600_000)
    metric(pg, NOW - MIN, "clean_rows", 1000)
    metric(pg, NOW - MIN, "null_user_rows", 20)
    commit(pg, NOW - MIN, n_in=1000, n_dlq=5)
    dlq(pg, "validator:rc.raw:7", NOW - timedelta(days=2))
    mart_hours(pg, [H11 - 2 * HOUR])
    mart_hours(pg, [H11], final=False)


def test_breaches_are_reported_with_hand_derived_values(pg):
    seed_breached(pg)
    got = by_check(monitor.collect(pg, NOW))
    assert {k: (r.value, r.ok) for k, r in got.items()} == {
        "freshness": (600.0, False),
        "null_rate": (2.0, False),
        "violation_rate": (0.5, False),
        "dlq_depth": (1.0, True),
        "dlq_age": (172_800.0, False),
        "gaps": (1.0, False),
        "missing_values": (1.0, False),
    }


def test_empty_database_is_stale_and_lacks_the_final_hour_but_nothing_else(pg):
    got = by_check(monitor.collect(pg, NOW))
    assert {k for k, r in got.items() if not r.ok} == {"freshness", "missing_values"}


def clear(pg):
    pg.execute("truncate ops.metric, ops.stream_commit, ops.dlq_index, mart.wiki_hourly")


def test_a_breach_pages_once_per_incident_and_again_after_it_clears(pg):
    seed_breached(pg)
    results = monitor.collect(pg, NOW)
    assert monitor.publish(pg, results) == 6
    assert monitor.publish(pg, results) == 0
    assert monitor.publish(pg, results) == 0
    clear(pg)
    seed_healthy(pg)
    assert monitor.publish(pg, monitor.collect(pg, NOW)) == 0
    assert pg.execute(
        "select count(*) from ops.alert where dedup_key like '%#closed-%'"
    ).fetchone() == (6,)
    clear(pg)
    seed_breached(pg)
    assert monitor.publish(pg, monitor.collect(pg, NOW)) == 6
    assert pg.execute("select count(*) from ops.alert").fetchone() == (12,)


def test_every_check_pages_or_warns_at_its_own_severity(pg, monkeypatch):
    monkeypatch.setattr(monitor, "DLQ_DEPTH_MAX", 0)
    seed_breached(pg)
    monitor.publish(pg, monitor.collect(pg, NOW))
    assert dict(pg.execute("select check_id, severity from ops.alert").fetchall()) == {
        "freshness": "page",
        "null_rate": "warn",
        "violation_rate": "warn",
        "dlq_depth": "warn",
        "dlq_age": "page",
        "gaps": "page",
        "missing_values": "page",
    }


def test_final_hour_is_due_after_h_plus_75_minutes_not_at_it(pg):
    due = datetime(2026, 12, 14, 12, 15, tzinfo=UTC)
    mart_hours(pg, [due - 2 * HOUR])
    assert by_check(monitor.collect(pg, due))["missing_values"].ok
    late = by_check(monitor.collect(pg, due + timedelta(milliseconds=1)))
    assert not late["missing_values"].ok


def test_cycle_commits_its_writes(scratch_dsn):
    with psycopg.connect(scratch_dsn) as tx, psycopg.connect(scratch_dsn) as other:
        monitor.cycle(tx, NOW)
        assert other.execute("select count(*) from ops.metric").fetchone() == (7,)
        assert other.execute("select count(*) from ops.alert").fetchone() == (2,)


def test_publish_sets_severity_owner_and_message(pg):
    seed_breached(pg)
    monitor.publish(pg, monitor.collect(pg, NOW))
    rows = dict(
        pg.execute(
            "select check_id, severity || '/' || owner || '/' || message from ops.alert"
        ).fetchall()
    )
    assert rows["freshness"] == "page/platform-obs/freshness rc.clean: 600 over limit 300"
    assert rows["null_rate"].startswith("warn/platform-obs/null_rate")


def test_main_once_records_metrics_and_alerts_and_exits_0(scratch_dsn, monkeypatch):
    monkeypatch.setenv("PG_DSN", scratch_dsn)
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    assert monitor.main(["--once"]) == 0
    with psycopg.connect(scratch_dsn) as conn:
        assert conn.execute("select count(*) from ops.metric").fetchone() == (7,)
        assert conn.execute("select count(*) from ops.alert").fetchone() == (2,)


def test_main_without_pg_dsn_exits_2(monkeypatch):
    monkeypatch.delenv("PG_DSN", raising=False)
    assert monitor.main(["--once"]) == 2


def test_main_with_unreachable_postgres_exits_3(monkeypatch):
    monkeypatch.setenv("PG_DSN", "postgresql://x:y@127.0.0.1:1/none?connect_timeout=1")
    assert monitor.main(["--once"]) == 3
