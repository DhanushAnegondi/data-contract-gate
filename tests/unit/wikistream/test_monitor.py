import os
from datetime import UTC, datetime, timedelta
from importlib.resources import files
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
import yaml
from psycopg import sql

from wikistream import monitor

CONTRACTS = Path(__file__).resolve().parents[3] / "contracts"
CONTRACT = CONTRACTS / "wiki.recentchange/v1/contract.yaml"
LIMITS = monitor.limits(yaml.safe_load(CONTRACT.read_text()))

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
    admin = psycopg.connect(ADMIN_DSN, autocommit=True, connect_timeout=3)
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
    got = by_check(monitor.collect(pg, NOW, LIMITS))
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
    got = by_check(monitor.collect(pg, NOW, LIMITS))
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
    got = by_check(monitor.collect(pg, NOW, LIMITS))
    assert {k for k, r in got.items() if not r.ok} == {"freshness", "missing_values"}


def clear(pg):
    pg.execute("truncate ops.metric, ops.stream_commit, ops.dlq_index, mart.wiki_hourly")


def test_a_breach_pages_once_per_incident_and_again_after_it_clears(pg):
    seed_breached(pg)
    results = monitor.collect(pg, NOW, LIMITS)
    assert monitor.publish(pg, results) == 6
    assert monitor.publish(pg, results) == 0
    assert monitor.publish(pg, results) == 0
    clear(pg)
    seed_healthy(pg)
    assert monitor.publish(pg, monitor.collect(pg, NOW, LIMITS)) == 0
    assert pg.execute(
        "select count(*) from ops.alert where dedup_key like '%#closed-%'"
    ).fetchone() == (6,)
    clear(pg)
    seed_breached(pg)
    assert monitor.publish(pg, monitor.collect(pg, NOW, LIMITS)) == 6
    assert pg.execute("select count(*) from ops.alert").fetchone() == (12,)


def test_every_check_pages_or_warns_at_its_own_severity(pg, monkeypatch):
    monkeypatch.setattr(monitor, "DLQ_DEPTH_MAX", 0)
    seed_breached(pg)
    monitor.publish(pg, monitor.collect(pg, NOW, LIMITS))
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
    assert by_check(monitor.collect(pg, due, LIMITS))["missing_values"].ok
    late = by_check(monitor.collect(pg, due + timedelta(milliseconds=1), LIMITS))
    assert not late["missing_values"].ok


def test_cycle_commits_its_writes(scratch_dsn):
    with psycopg.connect(scratch_dsn) as tx, psycopg.connect(scratch_dsn) as other:
        monitor.cycle(tx, NOW, LIMITS)
        assert other.execute("select count(*) from ops.metric").fetchone() == (7,)
        assert other.execute("select count(*) from ops.alert").fetchone() == (2,)


def test_publish_sets_severity_owner_and_message(pg):
    seed_breached(pg)
    monitor.publish(pg, monitor.collect(pg, NOW, LIMITS))
    rows = dict(
        pg.execute(
            "select check_id, severity || '/' || owner || '/' || message from ops.alert"
        ).fetchall()
    )
    assert rows["freshness"] == "page/platform-obs/freshness rc.clean: 600 over limit 300"
    assert rows["null_rate"].startswith("warn/platform-obs/null_rate")


def test_main_once_records_metrics_and_alerts_and_exits_0(scratch_dsn, monkeypatch):
    monkeypatch.setenv("PG_DSN", scratch_dsn)
    monkeypatch.setenv("CONTRACTS_DIR", str(CONTRACTS))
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
    monkeypatch.setenv("CONTRACTS_DIR", str(CONTRACTS))
    assert monitor.main(["--once"]) == 3


def tightened_contract(root):
    contract = yaml.safe_load(CONTRACT.read_text())
    tighter = {"latency": 2, "warnViolationRate": 0.05, "dlqTriage": 1}
    for sla in contract["slaProperties"]:
        sla["value"] = tighter.get(sla["property"], sla["value"])
        sla["unit"] = "h" if sla["property"] == "dlqTriage" else sla.get("unit")
    user = next(p for p in contract["schema"][0]["properties"] if p["name"] == "user")
    user["quality"][0]["mustBeLessOrEqualTo"] = 0.4
    folder = root / "wiki.recentchange" / "v1"
    folder.mkdir(parents=True)
    (folder / "contract.yaml").write_text(yaml.safe_dump(contract))
    return root


def test_main_takes_every_threshold_from_the_contract(scratch_dsn, monkeypatch, tmp_path):
    monkeypatch.setenv("PG_DSN", scratch_dsn)
    monkeypatch.setenv("CONTRACTS_DIR", str(tightened_contract(tmp_path)))
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    now = datetime.now(UTC)
    with psycopg.connect(scratch_dsn, autocommit=True) as pg:
        metric(pg, now - MIN, "max_produced_at_ms", now.timestamp() * 1000 - 180_000)
        metric(pg, now - MIN, "clean_rows", 1000)
        metric(pg, now - MIN, "null_user_rows", 5)
        commit(pg, now - MIN, n_in=1500, n_dlq=1)
        dlq(pg, "validator:rc.raw:7", now - 2 * HOUR)
    assert monitor.main(["--once"]) == 0
    with psycopg.connect(scratch_dsn) as conn:
        alerts = {c for (c,) in conn.execute("select check_id from ops.alert")}
    assert alerts == {"freshness", "null_rate", "violation_rate", "dlq_age", "missing_values"}
